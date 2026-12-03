"""Async PostgreSQL client: pool ownership, concurrency guards, timeouts.

Design notes (HANDOFF_02):
- Driver is asyncpg, imported lazily inside the default factory so that
  importing/constructing this module never touches the network and unit
  tests run without the driver installed.
- Order per operation: rate-limit wait -> semaphore (acquire_timeout) ->
  pool acquire (acquire_timeout) -> statement (query timeout). Bounding
  the semaphore and the pool acquire by the SAME acquire_timeout avoids
  stacked waits: the total pre-statement wait never exceeds ~2x the
  configured budget, and each stage raises the same AcquireTimeoutError.
- No HTTP traffic in this package; the async database driver is the only
  transport.
"""

from __future__ import annotations

import asyncio
import os
import time
import urllib.parse
from contextlib import asynccontextmanager
from typing import Any, Callable, Optional

from app.services.postgres.config.config_loader import PostgresConfig
from app.services.postgres.exceptions import (
    AcquireTimeoutError,
    PoolInitError,
    PostgresConnectionError,
    PostgresError,
    QueryTimeoutError,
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


class _ConnProxy:
    """Timeout-mapping wrapper for connections handed to transactions."""

    def __init__(self, conn: Any, client: PostgresClient) -> None:
        self._conn = conn
        self._client = client

    async def execute(self, sql: str, *args: Any, timeout: Optional[float] = None) -> Any:
        return await self._client._run_conn_op(self._conn, "execute", sql, args, timeout)

    async def fetch(self, sql: str, *args: Any, timeout: Optional[float] = None) -> Any:
        return await self._client._run_conn_op(self._conn, "fetch", sql, args, timeout)

    async def fetchrow(self, sql: str, *args: Any, timeout: Optional[float] = None) -> Any:
        return await self._client._run_conn_op(self._conn, "fetchrow", sql, args, timeout)

    async def fetchval(self, sql: str, *args: Any, timeout: Optional[float] = None) -> Any:
        return await self._client._run_conn_op(self._conn, "fetchval", sql, args, timeout)

    async def executemany(self, sql: str, args_list: Any,
                          timeout: Optional[float] = None) -> Any:
        return await self._client._run_conn_op(
            self._conn, "executemany", sql, (args_list,), timeout)

    async def copy_records_to_table(self, table: str, *, records: Any,
                                    columns: Any, schema_name: Any = None,
                                    timeout: Optional[float] = None) -> Any:
        return await self._client._copy_records(
            self._conn, table, records, columns, timeout,
            schema_name=schema_name)

    @asynccontextmanager
    async def atomic(self):
        """Single-transaction block on this connection.

        Real asyncpg connections expose transaction(). A connection without
        that primitive cannot guarantee atomicity, so fail loudly instead of
        silently running without a transaction.
        """
        tx = self._conn.transaction()
        if not hasattr(tx, "__aenter__"):
            raise PostgresError(
                "postgres connection does not support transactions"
            )
        async with tx:
            yield


class PostgresClient:
    """Owns exactly one asyncpg pool. initialize()/close() are idempotent."""

    def __init__(
        self,
        config: PostgresConfig,
        pool_factory: Optional[Callable[..., Any]] = None,
    ) -> None:
        self._config = config
        self._pool_factory = pool_factory or _default_pool_factory
        self._pool: Any = None
        self._init_lock = asyncio.Lock()
        self._semaphore = asyncio.Semaphore(config.concurrency.max_concurrent_operations)
        self._rate_limiter = _RateLimiter(
            getattr(config.concurrency, "max_operations_per_second", None)
        )

    @property
    def is_initialized(self) -> bool:
        return self._pool is not None

    def pool_status(self) -> dict:
        return {
            "initialized": self.is_initialized,
            "min_size": self._config.pool.min_size,
            "max_size": self._config.pool.max_size,
            "max_concurrent_operations": self._config.concurrency.max_concurrent_operations,
            "rate_limited": self._rate_limiter.enabled,
        }

    def _secrets(self) -> list[str]:
        found: list[str] = []
        for env_name in (
            self._config.connection.password_env,
            self._config.connection.admin_password_env,
        ):
            value = os.environ.get(env_name)
            if value:
                found.append(value)
        return found

    def _redacted_dsn(self) -> str:
        conn = self._config.connection
        return (
            f"postgresql://{conn.username}:***"
            f"@{conn.host}:{conn.port}/{conn.database}"
            f"?sslmode={conn.sslmode}"
        )

    def _build_dsn(self, *, for_admin: bool = False) -> str:
        conn = self._config.connection
        if for_admin:
            username = conn.admin_username
            password = os.environ.get(conn.admin_password_env, "")
            database = conn.admin_database
        else:
            username = conn.username
            password = os.environ.get(conn.password_env, "")
            database = conn.database
        # NOTE: only sslmode goes into the DSN. asyncpg rejects unknown
        # DSN params (e.g. connect_timeout); the connect timeout travels
        # via the pool factory's `timeout` kwarg instead (initialize()).
        query = urllib.parse.urlencode({"sslmode": conn.sslmode})
        return (
            f"postgresql://{urllib.parse.quote(username)}:"
            f"{urllib.parse.quote(password)}"
            f"@{conn.host}:{conn.port}/{database}?{query}"
        )

    async def initialize(self) -> None:
        if self._pool is not None:
            return
        async with self._init_lock:
            if self._pool is not None:
                return
            cfg = self._config
            try:
                self._pool = await self._pool_factory(
                    self._build_dsn(),
                    min_size=cfg.pool.min_size,
                    max_size=cfg.pool.max_size,
                    command_timeout=cfg.pool.command_timeout_seconds,
                    timeout=cfg.connection.connect_timeout_seconds,
                    max_queries=cfg.pool.max_queries,
                    max_inactive_connection_lifetime=(
                        cfg.pool.max_inactive_connection_lifetime
                    ),
                )
            except Exception as exc:
                raise PoolInitError(
                    f"postgres pool init failed: {self._redacted_dsn()}: "
                    f"{_redact(str(exc), self._secrets())}"
                ) from exc

    async def close(self) -> None:
        async with self._init_lock:
            pool, self._pool = self._pool, None
        if pool is None:
            return
        try:
            await pool.close()
        except Exception:
            pass

    def _require_pool(self) -> Any:
        if self._pool is None:
            raise PostgresError("postgres client is not initialized")
        return self._pool

    async def _enter_pool_conn(self) -> tuple[Any, Any]:
        """Acquire a live connection; caller must pass both to _exit_pool_conn.

        pool.acquire() is an async context manager in both asyncpg and the
        test fakes, so the blocking step is __aenter__, bounded here by
        acquire_timeout_seconds (same budget as the semaphore above, so the
        total pre-statement wait never stacks without bound).
        """
        pool = self._require_pool()
        budget = self._config.concurrency.acquire_timeout_seconds
        await self._rate_limiter.wait()
        try:
            await asyncio.wait_for(self._semaphore.acquire(), timeout=budget)
        except asyncio.TimeoutError as exc:
            raise AcquireTimeoutError(
                f"postgres: no operation slot within {budget}s"
            ) from exc
        acq = pool.acquire()
        if hasattr(acq, "__aenter__"):
            try:
                live = await asyncio.wait_for(acq.__aenter__(), timeout=budget)
            except asyncio.TimeoutError as exc:
                self._semaphore.release()
                raise AcquireTimeoutError(
                    f"postgres: pool acquire timed out after {budget}s"
                ) from exc
            except BaseException:
                self._semaphore.release()
                raise
            return acq, live
        try:
            try:
                live = await asyncio.wait_for(acq, timeout=budget)
            except asyncio.TimeoutError as exc:
                raise AcquireTimeoutError(
                    f"postgres: pool acquire timed out after {budget}s"
                ) from exc
            return None, live
        except BaseException:
            self._semaphore.release()
            raise

    async def _exit_pool_conn(self, acq: Any, live: Any) -> None:
        try:
            if acq is not None and hasattr(acq, "__aexit__"):
                try:
                    await acq.__aexit__(None, None, None)
                except Exception:
                    pass
            else:
                pool = self._pool
                release = getattr(pool, "release", None) if pool is not None else None
                if callable(release):
                    try:
                        result = release(live)
                        if asyncio.iscoroutine(result):
                            await result
                    except Exception:
                        pass
        finally:
            try:
                self._semaphore.release()
            except ValueError:
                pass

    async def _run_conn_op(
        self,
        conn: Any,
        op: str,
        sql: str,
        args: tuple,
        timeout: Optional[float],
    ) -> Any:
        effective = self._config.pool.command_timeout_seconds if timeout is None else timeout
        try:
            method = getattr(conn, op)
            return await asyncio.wait_for(method(sql, *args, timeout=effective),
                                          timeout=effective + 5.0)
        except asyncio.TimeoutError as exc:
            raise QueryTimeoutError(
                f"postgres {op} timed out: {_redact(sql, self._secrets())}"
            ) from exc
        except PostgresError:
            raise
        except Exception as exc:
            message = _redact(str(exc), self._secrets())
            if "timeout" in message.lower() or "Timeout" in type(exc).__name__:
                raise QueryTimeoutError(
                    f"postgres {op} timed out: {_redact(sql, self._secrets())}"
                ) from exc
            if isinstance(exc, (OSError, ConnectionError)):
                raise PostgresConnectionError(
                    f"postgres {op} connection failed: {message}"
                ) from exc
            raise

    async def _run(self, op: str, sql: str, args: tuple,
                   timeout: Optional[float]) -> Any:
        acq, live = await self._enter_pool_conn()
        try:
            return await self._run_conn_op(live, op, sql, args, timeout)
        finally:
            await self._exit_pool_conn(acq, live)

    async def execute(self, sql: str, *args: Any,
                      timeout: Optional[float] = None) -> Any:
        return await self._run("execute", sql, args, timeout)

    async def fetch(self, sql: str, *args: Any,
                    timeout: Optional[float] = None) -> Any:
        return await self._run("fetch", sql, args, timeout)

    async def fetchrow(self, sql: str, *args: Any,
                       timeout: Optional[float] = None) -> Any:
        return await self._run("fetchrow", sql, args, timeout)

    async def fetchval(self, sql: str, *args: Any,
                       timeout: Optional[float] = None) -> Any:
        return await self._run("fetchval", sql, args, timeout)

    async def executemany(self, sql: str, args_list: Any,
                          timeout: Optional[float] = None) -> Any:
        acq, live = await self._enter_pool_conn()
        try:
            return await self._run_conn_op(live, "executemany", sql,
                                           (args_list,), timeout)
        finally:
            await self._exit_pool_conn(acq, live)

    async def copy_records_to_table(self, table: str, *, records: Any,
                                    columns: Any, schema_name: Any = None,
                                    timeout: Optional[float] = None) -> Any:
        acq, live = await self._enter_pool_conn()
        try:
            return await self._copy_records(live, table, records, columns,
                                            timeout, schema_name=schema_name)
        finally:
            await self._exit_pool_conn(acq, live)

    async def _copy_records(self, conn: Any, table: str, records: Any,
                            columns: Any, timeout: Optional[float],
                            schema_name: Any = None) -> Any:
        effective = self._config.pool.command_timeout_seconds if timeout is None else timeout
        try:
            method = getattr(conn, "copy_records_to_table")
            kwargs: dict = dict(records=records, columns=columns,
                                timeout=effective)
            if schema_name is not None:
                kwargs["schema_name"] = schema_name
            return await asyncio.wait_for(
                method(table, **kwargs),
                timeout=effective + 5.0)
        except asyncio.TimeoutError as exc:
            raise QueryTimeoutError(
                f"postgres copy to {table} timed out"
            ) from exc
        except PostgresError:
            raise
        except Exception as exc:
            message = _redact(str(exc), self._secrets())
            if "timeout" in message.lower() or "Timeout" in type(exc).__name__:
                raise QueryTimeoutError(
                    f"postgres copy to {table} timed out"
                ) from exc
            if isinstance(exc, (OSError, ConnectionError)):
                raise PostgresConnectionError(
                    f"postgres copy connection failed: {message}"
                ) from exc
            raise

    @asynccontextmanager
    async def transaction(self):
        acq, live = await self._enter_pool_conn()
        try:
            yield _ConnProxy(live, self)
        finally:
            await self._exit_pool_conn(acq, live)


async def _default_pool_factory(dsn: str, **kwargs: Any) -> Any:
    try:
        import asyncpg  # lazy: never at module import
    except ImportError as exc:
        raise PoolInitError(
            "postgres driver missing: install asyncpg to use PostgresClient"
        ) from exc
    redacted = dsn.split("@")[-1] if "@" in dsn else dsn
    try:
        return await asyncpg.create_pool(dsn, **kwargs)
    except Exception as exc:
        raise PoolInitError(f"postgres pool init failed: {redacted}: {exc}") from exc
