"""PostgresService: the only public entry to the postgres module.

Facade over ConfigLoader, PostgresClient, ConnectionManager,
DatabaseManager, SchemaManager, and TelemetryRepository. External code
creates and calls only this class; internals are imported here, never
re-exported from the package root.

Lifecycle (FastAPI lifespan owns one instance; no global singleton):
- Exactly one service pool per instance (owned by one PostgresClient).
- initialize() is idempotent; close() is idempotent; re-initialize after
  close is allowed and builds a fresh pool.
- save()/load() before successful initialize() raise PostgresError.
- initialize() order: config load/validate -> server reachability (admin
  connection, no pool yet) -> database ensure -> service pool create ->
  schema/table/index ensure -> final service reachability check. Any
  mandatory step failing aborts with the pool torn down, so a failed
  initialize() never looks initialized.
"""

from __future__ import annotations

import asyncio
import os
import time
import uuid
from typing import Any, Callable, Optional, Sequence

from app.services.measurement import measurement as _measurement
from app.services.postgres.clients.postgres_client import PostgresClient
from app.services.postgres.config.config_loader import ConfigLoader, PostgresConfig
from app.services.postgres.exceptions import PostgresError, SaveValidationError
from app.services.postgres.managers.connection_manager import ConnectionManager
from app.services.postgres.managers.database_manager import DatabaseManager
from app.services.postgres.managers.schema_manager import SchemaManager
from app.services.postgres.repositories.telemetry_repository import (
    SaveResult,
    TelemetryRepository,
)


def _redact(text: str, secrets: list[str]) -> str:
    for secret in secrets:
        if secret:
            text = text.replace(secret, "***")
    return text


def new_batch_id() -> str:
    """Time-ordered batch id: 13-digit epoch-ms + 12 hex chars."""
    return f"{int(time.time() * 1000):013d}-{uuid.uuid4().hex[:12]}"


def _observe_latency(stage: str, seconds: float, *,
                    batch_id: str | None = None, count: int = 0) -> None:
    """Best-effort stage timing; measurement must never break the DB path."""
    try:
        _measurement().record_latency(
            stage=stage, seconds=seconds, batch_id=batch_id, count=count)
    except Exception:
        pass


class _FetchvalClient:
    """Minimal fetchval adapter so ConnectionManager can probe admin conns."""

    def __init__(self, conn_factory: Callable[[], Any]) -> None:
        self._conn_factory = conn_factory

    async def fetchval(self, sql: str, *args: Any, timeout: Any = None) -> Any:
        made = self._conn_factory()
        if hasattr(made, "__await__"):
            made = await made
        try:
            return await made.fetchval(sql, *args, timeout=timeout)
        finally:
            for attr in ("aclose", "close"):
                closer = getattr(made, attr, None)
                if callable(closer):
                    try:
                        result = closer()
                        if hasattr(result, "__await__"):
                            await result
                    except Exception:
                        pass
                    break


class PostgresService:
    """Single-instance facade. Construct cheaply; initialize() connects."""

    def __init__(
        self,
        config_path: Optional[str] = None,
        *,
        config: Optional[PostgresConfig] = None,
        client_factory: Optional[Callable[..., Any]] = None,
        admin_factory: Optional[Callable[[], Any]] = None,
    ) -> None:
        self._config_path = config_path
        self._config = config
        self._client_factory = client_factory
        self._admin_factory = admin_factory
        self._lock = asyncio.Lock()
        self._initialized = False
        self._status: dict = {}
        self._client: Optional[PostgresClient] = None
        self._repository: Optional[TelemetryRepository] = None

    @property
    def is_initialized(self) -> bool:
        return self._initialized and self._client is not None

    @property
    def allow_forward_without_db(self) -> bool:
        """Fail-open bypass switch from error_handling config (default False)."""
        if self._config is None:
            return False
        try:
            return bool(self._config.error_handling.allow_forward_without_db)
        except Exception:
            return False

    @property
    def max_batch_size(self) -> int:
        """Batch window for hot-path persists (storage.batch_size)."""
        try:
            return max(1, int(self._config.storage.batch_size))
        except Exception:
            return 1000

    def _require_ready(self) -> TelemetryRepository:
        if not self.is_initialized or self._repository is None:
            raise PostgresError(
                "postgres service is not initialized; call initialize() first"
            )
        return self._repository

    def _secrets(self) -> list[str]:
        if self._config is None:
            return []
        found: list[str] = []
        for env_name in (
            self._config.connection.password_env,
            self._config.connection.admin_password_env,
        ):
            value = os.environ.get(env_name)
            if value:
                found.append(value)
        return found

    async def initialize(self) -> dict:
        """Run A-J in order; idempotent on success; cleans up on failure."""
        if self._initialized:
            return dict(self._status)
        async with self._lock:
            if self._initialized:
                return dict(self._status)
            # A+B. Config load + validation (raises PostgresConfigError).
            config = self._config or ConfigLoader.load(self._config_path)
            self._config = config
            client = PostgresClient(config, pool_factory=self._client_factory)
            try:
                # C. Server reachability over a short-lived admin connection
                #    (no service pool exists yet).
                admin_probe = ConnectionManager(
                    _FetchvalClient(self._admin_factory_for(config)), config
                )
                await admin_probe.check()
                # D+E. Database existence / conditional creation (admin path).
                db_manager = DatabaseManager(config, self._admin_factory_for(config))
                db_state = await db_manager.ensure_database()
                # F. Service pool creation (service account only).
                await client.initialize()
                # G+H+I. Schema/table/index ensure over the service pool.
                schema_manager = SchemaManager(config, client)
                ensured = await schema_manager.ensure_all()
                # J. Final reachability over the service pool.
                final = ConnectionManager(client, config)
                final_ok = await final.check()
            except Exception:
                try:
                    await client.close()
                except Exception:
                    pass
                self._client = None
                self._repository = None
                self._initialized = False
                self._status = {}
                raise
            self._client = client
            self._repository = TelemetryRepository(config, client)
            self._initialized = True
            self._status = {
                "database": db_state,
                "schema": ensured.get("schema"),
                "table": ensured.get("table"),
                "final_check": final_ok,
            }
            return dict(self._status)

    def _admin_factory_for(self, config: PostgresConfig) -> Callable[[], Any]:
        if self._admin_factory is not None:
            return self._admin_factory
        return lambda: _default_admin_factory(config)

    def _retry_budget(self) -> tuple[int, float, float, float]:
        cfg = self._config.retry if self._config is not None else None
        if cfg is None:
            return 1, 0.0, 0.0, 2.0
        return (max(1, int(cfg.max_attempts) if cfg.max_attempts else 1),
                float(cfg.initial_delay_ms) / 1000.0,
                float(cfg.max_delay_ms) / 1000.0,
                float(cfg.backoff_multiplier))

    async def _with_retry(self, fn: Callable[[], Any]) -> Any:
        """Retry PostgresError with backoff; validation errors fail at once."""
        attempts, delay, cap, factor = self._retry_budget()
        last: Exception | None = None
        wait = delay
        for _ in range(attempts):
            try:
                return await fn()
            except SaveValidationError:
                raise
            except PostgresError as exc:
                last = exc
            if wait > 0:
                try:
                    await asyncio.sleep(min(wait, cap) if cap > 0 else wait)
                except asyncio.CancelledError:
                    raise
            wait = wait * factor if wait > 0 else delay
        assert last is not None
        raise last

    def _failure_policy(self) -> str:
        try:
            return str(self._config.error_handling.failure_policy)
        except Exception:
            return "raise"

    async def save(
        self,
        records: Sequence[Any],
        batch_id: Optional[str] = None,
        raw_payloads: Sequence[Any] | None = None,
    ) -> SaveResult:
        """Persist records; generate a time-ordered batch id when omitted.

        Passing an explicit batch_id reuses it verbatim, so DB retries can
        safely reuse the same id (repository is idempotent on message_id).
        Retries reuse one generated id across attempts (never a new id per
        attempt) and honor the configured retry budget.
        """
        repo = self._require_ready()
        bid = batch_id if batch_id is not None else new_batch_id()
        try:
            n = len(records)  # type: ignore[arg-type]
        except TypeError:
            n = 0
        start = time.perf_counter()
        try:
            return await self._with_retry(lambda: repo.save(records, bid,
                                                            raw_payloads))
        finally:
            _observe_latency("postgres_save", time.perf_counter() - start,
                             batch_id=bid, count=n)

    def prepare_rows(self, records: Sequence[Any],
                     batch_id: str) -> list:
        """Pure CPU row build for worker-thread offload. Never awaits."""
        return self._require_ready().prepare_rows(records, batch_id)

    async def persist_rows(self, rows: list,
                           batch_id: str) -> Any:
        """Write pre-built rows with the standard retry budget."""
        repo = self._require_ready()
        start = time.perf_counter()
        try:
            return await self._with_retry(
                lambda: repo.persist_rows(rows, batch_id))
        finally:
            _observe_latency("postgres_save", time.perf_counter() - start,
                             batch_id=batch_id, count=len(rows))

    async def load(self, batch_id: str, *, limit: int | None = None) -> list:
        repo = self._require_ready()
        start = time.perf_counter()
        try:
            return await self._with_retry(
                lambda: repo.load(batch_id, limit=limit))
        finally:
            _observe_latency("postgres_load", time.perf_counter() - start,
                             batch_id=batch_id)

    async def save_and_load(
        self,
        records: Sequence[Any],
        batch_id: Optional[str] = None,
        raw_payloads: Sequence[Any] | None = None,
    ) -> list:
        """Save then re-read the same batch; no cross-batch leakage.

        failure_policy "drop"/"return_verified" return [] instead of
        raising (atomic batches have no partial subset to return);
        "raise" (default) propagates.
        """
        try:
            result = await self.save(records, batch_id, raw_payloads)
        except Exception:
            if self._failure_policy() in ("drop", "return_verified"):
                return []
            raise
        if result.requested == 0:
            return []
        try:
            return await self.load(result.batch_id)
        except Exception:
            if self._failure_policy() in ("drop", "return_verified"):
                return []
            raise

    async def health_check(self) -> dict:
        if not self.is_initialized or self._config is None or self._client is None:
            return {"status": "uninitialized", "initialized": False}
        try:
            ok = await ConnectionManager(self._client, self._config).check()
        except Exception as exc:
            return {
                "status": "degraded",
                "initialized": True,
                "error": _redact(str(exc), self._secrets()),
            }
        return {
            "status": "healthy" if ok else "degraded",
            "initialized": True,
        }

    async def close(self) -> None:
        async with self._lock:
            client, self._client = self._client, None
            self._repository = None
            self._initialized = False
            self._status = {}
        if client is not None:
            try:
                await client.close()
            except Exception:
                pass


async def _default_admin_factory(config: PostgresConfig) -> Any:
    """Short-lived admin connection (no pool). Lazy driver import."""
    try:
        import asyncpg
    except ImportError as exc:
        from app.services.postgres.exceptions import PoolInitError

        raise PoolInitError(
            "postgres driver missing: install asyncpg to use PostgresService"
        ) from exc
    import urllib.parse

    conn = config.connection
    password = os.environ.get(conn.admin_password_env, "")
    dsn = (
        f"postgresql://{urllib.parse.quote(conn.admin_username)}:"
        f"{urllib.parse.quote(password)}"
        f"@{conn.host}:{conn.port}/{conn.admin_database}"
        f"?sslmode={conn.sslmode}"
    )
    return await asyncpg.connect(dsn, timeout=config.connection.connect_timeout_seconds)
