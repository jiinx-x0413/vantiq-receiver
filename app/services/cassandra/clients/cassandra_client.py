"""Cassandra client: session lifecycle, prepared statements, async bridge.

Mirrors app/services/postgres/clients/postgres_client.py: the session is
acquired through a bounded slot (rate limiter -> semaphore with an acquire
budget), statements run under a dual timeout, timeouts and connection
failures map onto the Cassandra error taxonomy, and secrets never leak
into messages.

Differences from the Postgres client (Cassandra realities, not style):
- No pool: the driver multiplexes over one shared session, so the "slot"
  is just the semaphore. Prepared-statement handles are cached once.
- The hot path never blocks the event loop: blocking driver calls
  (connect / prepare / shutdown / DDL) run in a dedicated single
  executor, while CQL reads/writes go through execute_async bridged onto
  asyncio futures. Driver callbacks cross into the loop exclusively via
  call_soon_threadsafe.
- CQL text is built from the validated config at connect time (one
  registry); the repository only ever names statements.

Importing this module never imports the driver: it is imported lazily
inside the connect path.
"""

from __future__ import annotations

import asyncio
import os
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Optional

from app.services.cassandra.config.config_loader import CassandraConfig
from app.services.cassandra.errors import (
    CassandraAcquireTimeoutError,
    CassandraConnectionError,
    CassandraError,
    classify,
)


def _redact(text: str, secrets: list[str]) -> str:
    cleaned = text
    for secret in secrets:
        if secret:
            cleaned = cleaned.replace(secret, "***")
    return cleaned


class _RateLimiter:
    """Token-bucket pacing. Disabled when max_per_second is None or <= 0."""

    def __init__(self, max_per_second: Optional[float]) -> None:
        self._max_per_second = max_per_second
        self._allowance = max_per_second or 0.0
        self._updated = time.monotonic()
        self._lock = asyncio.Lock()

    @property
    def enabled(self) -> bool:
        return self._max_per_second is not None and self._max_per_second > 0

    async def wait(self) -> None:
        if not self.enabled:
            return
        async with self._lock:
            now = time.monotonic()
            elapsed = now - self._updated
            self._allowance = min(
                float(self._max_per_second),
                self._allowance + elapsed * float(self._max_per_second),
            )
            self._updated = now
            if self._allowance >= 1.0:
                self._allowance -= 1.0
                return
            deficit = (1.0 - self._allowance) / float(self._max_per_second)
        # Sleep outside the lock so concurrent waiters are not serialized
        # behind one sleeper; re-enter to consume the allowance.
        await asyncio.sleep(deficit)
        async with self._lock:
            self._updated = time.monotonic()
            self._allowance = 0.0


def _is_awaitable(value: Any) -> bool:
    return asyncio.iscoroutine(value) or hasattr(value, "__await__")


def _try_import_cluster() -> Any:
    """Import Cluster, working around the driver's import-time default.

    cassandra.cluster resolves its default connection class at import
    from (gevent, eventlet, libev, asyncore). On interpreters without
    all four (e.g. CPython 3.12 without the libev C extension, where
    asyncore no longer exists), the import itself raises
    DependencyException even though the pure-asyncio reactor shipped
    with the driver would work. In that case only, alias the asyncio
    reactor into the asyncore slot so the import machinery succeeds;
    sessions still get an explicitly chosen connection class.
    """
    try:
        from cassandra.cluster import Cluster

        return Cluster
    except Exception as exc:
        if "default connection class" not in str(exc):
            raise
    import sys
    import types

    try:
        from cassandra.io.asyncioreactor import AsyncioConnection
    except ImportError as import_exc:
        raise CassandraConnectionError(
            "cassandra driver cannot load any connection class: "
            "install the libev extension or use Python < 3.12"
        ) from import_exc
    shim = types.ModuleType("cassandra.io.asyncorereactor")
    shim.AsyncoreConnection = AsyncioConnection
    sys.modules.setdefault("cassandra.io.asyncorereactor", shim)
    try:
        from cassandra.cluster import Cluster

        return Cluster
    except Exception as retry_exc:
        raise CassandraConnectionError(
            "cassandra driver cannot load any connection class: "
            f"{retry_exc}"
        ) from retry_exc


def driver_usable() -> bool:
    """True when a live Cluster can be built in this interpreter.

    Importing cassandra.cluster can raise DependencyException (not
    ImportError) on interpreters without any default connection class.
    The client works around that at connect time; this probe reports
    whether that workaround succeeds, so live-gated checks skip cleanly
    instead of failing at import.
    """
    try:
        return _try_import_cluster() is not None
    except Exception:
        return False


def _build_statements(config: CassandraConfig) -> dict:
    """Assemble every CQL statement from the validated schema config.

    Identifiers were allowlisted by ConfigLoader, so they interpolate
    verbatim here (same trust rule as the Postgres client).
    """
    by_name = {t.name: t for t in config.schema.tables}
    points = by_name["telemetry_by_batch"]
    dedup = by_name["message_dedup"]
    ks = config.schema.keyspace
    point_cols = ", ".join(f'"{c.name}"' for c in points.columns)
    placeholders = ", ".join("?" for _ in points.columns)
    return {
        "ins_point": (
            f'INSERT INTO "{ks}"."{points.name}" ({point_cols}) '
            f"VALUES ({placeholders})"
        ),
        "claim_dedup": (
            f'INSERT INTO "{ks}"."{dedup.name}" '
            f'("{dedup.column_names()[0]}", "{dedup.column_names()[1]}", '
            f'"{dedup.column_names()[2]}") VALUES (?, ?, ?) IF NOT EXISTS'
        ),
        "sel_dedup": (
            f'SELECT "{dedup.column_names()[1]}" FROM "{ks}"."{dedup.name}" '
            f'WHERE "{dedup.column_names()[0]}" = ?'
        ),
        "sel_batch": (
            f"SELECT {point_cols} FROM \"{ks}\".\"{points.name}\" "
            f'WHERE "{points.partition_keys()[0]}" = ?'
        ),
        "ping": "SELECT release_version FROM system.local",
    }


class CassandraClient:
    """Owns exactly one driver session. initialize()/close() are idempotent."""

    def __init__(
        self,
        config: CassandraConfig,
        session_factory: Optional[Callable[[], Any]] = None,
    ) -> None:
        self._config = config
        self._session_factory = session_factory
        self._session: Any = None
        self._prepared: dict = {}
        self._statements = _build_statements(config)
        self._init_lock = asyncio.Lock()
        self._prep_lock = asyncio.Lock()
        self._executor = ThreadPoolExecutor(max_workers=1,
                                            thread_name_prefix="cass-admin")
        self._semaphore = asyncio.Semaphore(
            max(1, int(config.session.max_concurrent_operations)))
        self._rate_limiter = _RateLimiter(
            config.session.max_operations_per_second or None)

    @property
    def is_initialized(self) -> bool:
        return self._session is not None

    @property
    def max_batch_size(self) -> int:
        return max(1, int(self._config.storage.batch_size))

    @property
    def dedup_lwt(self) -> bool:
        return bool(self._config.storage.dedup_lwt)

    def session_status(self) -> dict:
        return {
            "initialized": self.is_initialized,
            "contact_points": list(self._config.connection.contact_points),
            "keyspace": self._config.schema.keyspace,
            "max_concurrent_operations":
                self._config.session.max_concurrent_operations,
            "rate_limited": self._rate_limiter.enabled,
        }

    def _secrets(self) -> list[str]:
        found: list[str] = []
        env_name = self._config.connection.password_env
        if env_name:
            value = os.environ.get(env_name)
            if value:
                found.append(value)
        return found

    def _redacted_contact(self) -> str:
        conn = self._config.connection
        hosts = ",".join(conn.contact_points)
        user = f"{conn.username}:***@" if conn.username else ""
        return (f"cassandra://{user}{hosts}:{conn.port}/"
                f"{self._config.schema.keyspace}")

    def _require_session(self) -> Any:
        if self._session is None:
            raise CassandraConnectionError(
                "cassandra client is not initialized; call initialize() first"
            )
        return self._session

    async def initialize(self) -> None:
        if self._session is not None:
            return
        async with self._init_lock:
            if self._session is not None:
                return
            if self._session_factory is not None:
                made = self._session_factory()
                if _is_awaitable(made):
                    made = await made
                if made is None:
                    raise CassandraConnectionError(
                        "cassandra session factory returned None"
                    )
                self._session = made
                return
            loop = asyncio.get_running_loop()
            try:
                self._session = await loop.run_in_executor(
                    self._executor, self._blocking_connect)
            except CassandraError:
                raise
            except Exception as exc:
                raise classify(exc) from exc

    # Backwards-compatible alias for the pre-config embedding seam.
    async def connect(self) -> None:
        await self.initialize()

    def _blocking_connect(self) -> Any:
        Cluster = _try_import_cluster()
        from cassandra.policies import (
            DCAwareRoundRobinPolicy,
            FallthroughRetryPolicy,
            TokenAwarePolicy,
        )

        conn = self._config.connection
        password = None
        if conn.password_env:
            password = os.environ.get(conn.password_env, "")
        auth_provider = None
        if conn.username:
            from cassandra.auth import PlainTextAuthProvider

            auth_provider = PlainTextAuthProvider(
                username=conn.username,
                password=password or "",
            )
        cluster_kwargs = dict(
            contact_points=list(conn.contact_points),
            port=int(conn.port),
            # Stable native protocol: the driver negotiates the newest
            # beta protocol (v5+) by default, which has produced CRC
            # framing errors against this cluster under load. v4 is the
            # long-standing stable wire protocol and covers everything
            # this backend uses (prepared statements, paging, LWT).
            protocol_version=4,
            load_balancing_policy=TokenAwarePolicy(
                DCAwareRoundRobinPolicy(local_dc=conn.local_dc)),
            auth_provider=auth_provider,
            connect_timeout=float(conn.connect_timeout_seconds),
            # Driver never retries: the service owns the retry policy.
            default_retry_policy=FallthroughRetryPolicy(),
        )
        cluster = None
        try:
            cluster = Cluster(**cluster_kwargs)
            session = cluster.connect()
        except Exception as exc:
            if cluster is not None:
                try:
                    cluster.shutdown()
                except Exception:
                    pass
            raise classify(exc) from exc
        try:
            session.default_timeout = float(conn.request_timeout_seconds)
            session._cassandra_cluster = cluster
            # Prepared handles are created lazily after the keyspace is
            # ensured (see _ensure_handle); preparing here would fail
            # with "no keyspace specified" on a fresh cluster.
            return session
        except Exception as exc:
            try:
                cluster.shutdown()
            except Exception:
                pass
            raise classify(exc) from exc

    async def close(self) -> None:
        async with self._init_lock:
            session, self._session = self._session, None
            self._prepared = {}
        if session is None:
            self._shutdown_executor()
            return
        shutdown = getattr(session, "shutdown", None)
        cluster = getattr(session, "_cassandra_cluster", None)

        def _shutdown() -> None:
            if callable(shutdown):
                try:
                    shutdown()
                except Exception:
                    pass
            if cluster is not None:
                try:
                    cluster.shutdown()
                except Exception:
                    pass

        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            _shutdown()
            self._shutdown_executor()
            return
        try:
            await loop.run_in_executor(self._executor, _shutdown)
        except Exception:
            pass
        self._shutdown_executor()

    def _shutdown_executor(self) -> None:
        try:
            self._executor.shutdown(wait=False, cancel_futures=True)
        except TypeError:
            try:
                self._executor.shutdown(wait=False)
            except Exception:
                pass
        except Exception:
            pass

    async def run_blocking(self, fn: Callable, *args: Any) -> Any:
        """Run a blocking driver call on the client's admin executor."""
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(self._executor, fn, *args)

    async def _enter_session_slot(self) -> Any:
        """Acquire an operation slot; caller must call _exit_session_slot.

        Mirrors the Postgres pool-slot protocol: rate-limiter wait first,
        then a semaphore acquire bounded by acquire_timeout_seconds, so
        the total pre-statement wait never stacks without bound.
        """
        budget = self._config.session.acquire_timeout_seconds
        await self._rate_limiter.wait()
        try:
            await asyncio.wait_for(self._semaphore.acquire(), timeout=budget)
        except asyncio.TimeoutError as exc:
            raise CassandraAcquireTimeoutError(
                f"cassandra: no operation slot within {budget}s"
            ) from exc
        return self._require_session()

    def _exit_session_slot(self) -> None:
        try:
            self._semaphore.release()
        except ValueError:
            pass

    async def _ensure_handle(self, name: str, session: Any = None) -> Any:
        if name in self._prepared:
            return self._prepared[name]
        async with self._prep_lock:
            if name in self._prepared:
                return self._prepared[name]
            session = (session if session is not None
                       else self._require_session())
            if callable(getattr(session, "execute_prepared", None)):
                # Session-double path: dispatches on the logical name.
                self._prepared[name] = name
                return name
            cql = self._statements[name]
            prepare = getattr(session, "prepare", None)
            if not callable(prepare):
                raise CassandraConnectionError(
                    "cassandra session supports neither execute_prepared "
                    "nor prepare"
                )
            loop = asyncio.get_running_loop()
            try:
                handle = await loop.run_in_executor(
                    self._executor, prepare, cql)
            except Exception as exc:
                raise classify(exc) from exc
            self._prepared[name] = handle
            return handle

    async def _run_session_op(self, name: str, params: Any,
                              timeout: Optional[float]) -> Any:
        """Run one prepared statement with dual timeout mapping."""
        effective = (self._config.connection.request_timeout_seconds
                     if timeout is None else timeout)
        session = await self._enter_session_slot()
        try:
            handle = await self._ensure_handle(name, session)
            return await asyncio.wait_for(
                self._execute_async(session, handle, params,
                                    timeout=effective, name=name),
                timeout=effective + 5.0)
        except asyncio.TimeoutError as exc:
            raise CassandraQueryTimeoutError(
                f"cassandra {name} timed out after {effective}s"
            ) from exc
        except CassandraError:
            raise
        except Exception as exc:
            raise classify(exc) from exc
        finally:
            self._exit_session_slot()

    async def _ensure_handle(self, name: str, session: Any = None) -> Any:
        if name in self._prepared:
            return self._prepared[name]
        async with self._prep_lock:
            if name in self._prepared:
                return self._prepared[name]
            session = session if session is not None else self._require_session()
            if callable(getattr(session, "execute_prepared", None)):
                # Session-double path: dispatches on the logical name.
                self._prepared[name] = name
                return name
            cql = self._statements[name]
            prepare = getattr(session, "prepare", None)
            if not callable(prepare):
                raise CassandraConnectionError(
                    "cassandra session supports neither execute_prepared "
                    "nor prepare"
                )
            loop = asyncio.get_running_loop()
            try:
                handle = await loop.run_in_executor(
                    self._executor, prepare, cql)
            except Exception as exc:
                raise classify(exc) from exc
            self._prepared[name] = handle
            return handle

    def _bind(self, handle: Any, params: Any) -> Any:
        """Bind params and stamp the configured consistency level."""
        bind = getattr(handle, "bind", None)
        if not callable(bind):
            return (handle, params)
        try:
            bound = bind(params)
        except Exception as exc:
            raise classify(exc) from exc
        try:
            from cassandra import ConsistencyLevel
        except ImportError:
            return bound
        level = getattr(ConsistencyLevel, self._config.connection.consistency,
                        None)
        if level is not None:
            try:
                bound.consistency_level = level
            except Exception:
                pass
        return bound

    async def _execute_async(self, session: Any, handle: Any, params: Any,
                             timeout: float, name: str,
                             paging: Optional[dict] = None) -> Any:
        """Bridge driver ResponseFuture callbacks onto an asyncio future.

        Driver callbacks run on driver IO threads, so results cross into
        the loop exclusively via `call_soon_threadsafe`.
        """
        execute_async = getattr(session, "execute_async", None)
        if not callable(execute_async):
            raise CassandraConnectionError(
                "cassandra session supports neither execute_prepared "
                "nor execute_async"
            )
        loop = asyncio.get_running_loop()
        waiter: asyncio.Future = loop.create_future()

        def _settle(rows: Any, exc: Any) -> None:
            if waiter.done():
                return
            if exc is not None:
                waiter.set_exception(exc)
            else:
                waiter.set_result(rows)

        def _on_success(rows: Any) -> None:
            loop.call_soon_threadsafe(_settle, rows, None)

        def _on_error(exc: BaseException) -> None:
            loop.call_soon_threadsafe(_settle, None, exc)

        query = self._bind(handle, params)
        try:
            if isinstance(query, tuple):
                future = execute_async(query[0], query[1],
                                       **(paging or {}))
            elif paging:
                future = execute_async(query, **paging)
            else:
                future = execute_async(query)
        except TypeError:
            try:
                if isinstance(query, tuple):
                    future = execute_async(query[0], query[1])
                else:
                    future = execute_async(query)
            except Exception as exc:
                raise classify(exc) from exc
        except Exception as exc:
            raise classify(exc) from exc
        try:
            future.add_callbacks(_on_success, _on_error)
        except Exception as exc:
            raise classify(exc) from exc
        try:
            result = await asyncio.wait_for(waiter, timeout=timeout)
        except asyncio.TimeoutError as exc:
            from app.services.cassandra.errors import CassandraTimeoutError

            raise CassandraTimeoutError(
                f"cassandra {name} timed out after {timeout}s") from exc
        except CassandraError:
            raise
        except Exception as exc:
            # The waiter re-raises whatever the driver thread stored, so
            # raw driver errors surface here, not as a return value.
            raise classify(exc) from exc
        if isinstance(result, BaseException):
            raise classify(result) from result
        return result

    async def execute_prepared(self, name: str, params: Any,
                               timeout_s: Optional[float] = None) -> Any:
        session = await self._enter_session_slot()
        try:
            return await self._dispatch(session, name, params,
                                        timeout_s=timeout_s)
        finally:
            self._exit_session_slot()

    async def _dispatch(self, session: Any, name: str, params: Any,
                        timeout_s: Optional[float] = None) -> Any:
        handle = await self._ensure_handle(name, session)
        direct = getattr(session, "execute_prepared", None)
        if callable(direct):
            try:
                result = direct(name, params, timeout_s=timeout_s)
                if _is_awaitable(result):
                    budget = (self._config.connection.request_timeout_seconds
                              if timeout_s is None else float(timeout_s))
                    result = await asyncio.wait_for(result, timeout=budget)
                return result
            except asyncio.TimeoutError as exc:
                from app.services.cassandra.errors import CassandraTimeoutError

                raise CassandraTimeoutError(
                    f"cassandra {name} timed out after {timeout_s}s"
                ) from exc
            except CassandraError:
                raise
            except Exception as exc:
                raise classify(exc) from exc
        return await self._execute_async(
            session, handle, params,
            timeout=(self._config.connection.request_timeout_seconds
                     if timeout_s is None else float(timeout_s)),
            name=name)

    async def execute_concurrent(self, stmts: list, max_inflight: int = 0) -> list:
        """Bounded concurrent execution on the client's shared semaphore.

        Never an unbounded gather. max_inflight optionally tightens the
        bound for one call; the default is the configured session maximum.
        """
        if max_inflight:
            limit = max(1, int(max_inflight))
            semaphore = asyncio.Semaphore(limit)
        else:
            semaphore = self._semaphore
        results: list = [None] * len(stmts)

        async def _one(index: int, item: Any) -> None:
            name, params = item[0], item[1]
            await self._rate_limiter.wait()
            async with semaphore:
                results[index] = await self._dispatch(
                    self._require_session(), name, params)

        await asyncio.gather(
            *(_one(i, item) for i, item in enumerate(stmts)))
        return results

    async def fetch_batch(self, batch_id: str,
                          limit: Optional[int] = None,
                          timeout_s: Optional[float] = None) -> list:
        session = self._require_session()
        fetcher = getattr(session, "fetch_batch", None)
        if callable(fetcher):
            try:
                result = fetcher(batch_id, limit=limit)
                if _is_awaitable(result):
                    result = await result
                return list(result or [])
            except CassandraError:
                raise
            except Exception as exc:
                raise classify(exc) from exc
        return await self._fetch_paged(session, batch_id, limit,
                                       timeout_s=timeout_s)

    async def _fetch_paged(self, session: Any, batch_id: str,
                           limit: Optional[int],
                           timeout_s: Optional[float] = None) -> list:
        handle = await self._ensure_handle("sel_batch", session)
        page_size = max(1, int(self._config.load.fetch_page_size))
        out: list = []
        await self._rate_limiter.wait()
        budget = (float(self._config.load.query_timeout_seconds)
                  if timeout_s is None else float(timeout_s))

        async def _one_page(state: Any) -> Any:
            paging: dict = {"fetch_size": page_size}
            if state is not None:
                paging["paging_state"] = state
            async with self._semaphore:
                return await self._execute_async(
                    session, handle, (batch_id,), budget,
                    name="sel_batch", paging=paging)

        state: Any = None
        try:
            while True:
                page = await asyncio.wait_for(_one_page(state), timeout=budget)
                rows = list(page.current_rows) if hasattr(page, "current_rows") \
                    else list(page)
                out.extend(rows)
                if limit is not None and len(out) >= limit:
                    return out[:limit]
                state = getattr(page, "paging_state", None)
                if not getattr(page, "has_more_pages", False) or state is None:
                    return out
        except asyncio.TimeoutError as exc:
            from app.services.cassandra.errors import CassandraTimeoutError

            raise CassandraTimeoutError(
                f"cassandra fetch batch timed out after {budget}s") from exc
        except CassandraError:
            raise
        except Exception as exc:
            raise classify(exc) from exc
