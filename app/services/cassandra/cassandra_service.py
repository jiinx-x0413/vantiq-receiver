"""CassandraService: the only public entry to the cassandra module.

Facade over ConfigLoader, CassandraClient, CassandraSchemaManager,
and CassandraTelemetryRepository. External code creates and calls only
this class; internals are imported here, never re-exported from the
package root.

Lifecycle (mirrors PostgresService):
- Exactly one service session per instance (owned by one CassandraClient).
- initialize() is idempotent; close() is idempotent; re-initialize after
  close is allowed and builds a fresh session.
- save()/load() before successful initialize() raise CassandraError.
- initialize() order: config load/validate -> session connect ->
  keyspace/table ensure -> final reachability check. Any mandatory step
  failing aborts with the session torn down, so a failed initialize()
  never looks initialized.
"""

from __future__ import annotations

import asyncio
import os
import time
import uuid
from typing import Any, Callable, Optional, Sequence

from app.services.measurement import measurement as _measurement
from app.services.cassandra.clients.cassandra_client import CassandraClient
from app.services.cassandra.config.config_loader import (
    CassandraConfig,
    ConfigLoader,
)
from app.services.cassandra.errors import (
    CassandraError,
    CassandraLoadError,
    CassandraSaveError,
    CassandraValidationError,
)
from app.services.cassandra.managers.schema_manager import (
    CassandraSchemaManager,
)
from app.services.cassandra.repositories.telemetry_repository import (
    TelemetryRepository,
)
from app.services.storage_protocol import SaveResult


def _redact(text: str, secrets: list[str]) -> str:
    for secret in secrets:
        if secret:
            text = text.replace(secret, "***")
    return text


def new_batch_id() -> str:
    """Time-ordered batch id: 13-digit epoch-ms + 12 hex chars."""
    return f"{int(time.time() * 1000):013d}-{uuid.uuid4().hex[:12]}"


def _chunks(records: list, size: int) -> list:
    """Split records into max_batch_size chunks (one CQL partition each)."""
    size = max(1, int(size))
    return [records[i:i + size] for i in range(0, len(records), size)]


def _observe_latency(stage: str, seconds: float, *,
                     batch_id: str | None = None, count: int = 0) -> None:
    """Best-effort stage timing; measurement must never break the DB path."""
    try:
        _measurement().record_latency(
            stage=stage, seconds=seconds, batch_id=batch_id, count=count)
    except Exception:
        pass


class _NotInitializedError(CassandraError):
    """save()/load() before successful initialize()."""


class CassandraService:
    """Single-instance facade. Construct cheaply; initialize() connects."""

    def __init__(
        self,
        config_path: Optional[str] = None,
        *,
        config: Optional[CassandraConfig] = None,
        client_factory: Optional[Callable[..., Any]] = None,
        session_factory: Optional[Callable[[], Any]] = None,
    ) -> None:
        self._config_path = config_path
        self._config = config
        self._client_factory = client_factory
        self._session_factory = session_factory
        self._lock = asyncio.Lock()
        self._initialized = False
        self._status: dict = {}
        self._client: Optional[CassandraClient] = None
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
            return 5000

    def _require_ready(self) -> TelemetryRepository:
        if not self.is_initialized or self._repository is None:
            raise _NotInitializedError(
                "cassandra service is not initialized; call initialize() first"
            )
        return self._repository

    def _secrets(self) -> list[str]:
        if self._config is None:
            return []
        env_name = self._config.connection.password_env
        value = os.environ.get(env_name) if env_name else None
        return [value] if value else []

    async def initialize(self) -> dict:
        """Run config -> connect -> schema ensure -> probe, idempotently."""
        if self._initialized:
            return dict(self._status)
        async with self._lock:
            if self._initialized:
                return dict(self._status)
            # A+B. Config load + validation (raises CassandraConfigError).
            config = self._config or ConfigLoader.load(self._config_path)
            self._config = config
            client = self._build_client(config)
            try:
                # C. Session connect (service keyspace not yet ensured).
                await client.initialize()
                # D+E. Keyspace/table ensure over the session.
                schema_manager = CassandraSchemaManager(client, config)
                ensured = await schema_manager.ensure_all()
                # F. Final reachability over the session.
                final_ok = await schema_manager.check()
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
                "keyspace": ensured.get("keyspace"),
                "tables": ensured.get("tables"),
                "final_check": final_ok,
            }
            return dict(self._status)

    def _build_client(self, config: CassandraConfig) -> CassandraClient:
        if self._client_factory is not None:
            made = self._client_factory(config)
            if isinstance(made, CassandraClient):
                return made
            return CassandraClient(config, session_factory=lambda: made)
        return CassandraClient(config,
                               session_factory=self._session_factory)

    def _retry_budget(self) -> tuple[int, float, float, float]:
        cfg = self._config.retry if self._config is not None else None
        if cfg is None:
            return 5, 0.2, 2.0, 2.0
        return (max(1, int(cfg.max_attempts) if cfg.max_attempts else 1),
                float(cfg.initial_delay_ms) / 1000.0,
                float(cfg.max_delay_ms) / 1000.0,
                float(cfg.backoff_multiplier))

    async def _with_retry(self, fn: Callable[[], Any]) -> Any:
        """Retry transient failures only; deterministic outcomes fail fast.

        Timeouts, unavailability, and connection loss may leave the write
        outcome unknown, so they retry (the dedup claim makes retries
        converge). Save/Load mismatches, corrupt payloads, and validation
        errors are deterministic — retrying them is a storm amplifier —
        so they propagate immediately to the failure policy.
        """
        from app.services.cassandra.errors import (
            CassandraConnectionError,
            CassandraTimeoutError,
            CassandraUnavailableError,
        )

        attempts, delay, cap, factor = self._retry_budget()
        last: Exception | None = None
        wait = delay
        for _ in range(attempts):
            try:
                return await fn()
            except (CassandraValidationError, _NotInitializedError):
                raise
            except (CassandraTimeoutError, CassandraUnavailableError,
                    CassandraConnectionError) as exc:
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

    def prepare_rows(self, records: Sequence[Any],
                     batch_id: str) -> list:
        """Pure CPU row build for worker-thread offload. Never awaits."""
        return self._require_ready().prepare_rows(records, batch_id)

    async def persist_rows(self, rows: list,
                           batch_id: str) -> SaveResult:
        """Write pre-built rows with the standard retry budget."""
        repo = self._require_ready()
        start = time.perf_counter()
        try:
            return await self._with_retry(
                lambda: repo.persist_rows(rows, batch_id))
        finally:
            _observe_latency("cassandra_save", time.perf_counter() - start,
                             batch_id=batch_id, count=len(rows))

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
        One call holds at most max_batch_size records in one batch (one
        CQL partition); larger inputs must go through save_and_load,
        which chunks them.
        """
        repo = self._require_ready()
        bid = batch_id if batch_id is not None else new_batch_id()
        try:
            n = len(records)  # type: ignore[arg-type]
        except TypeError:
            n = 0
        start = time.perf_counter()
        try:
            return await self._with_retry(
                lambda: repo.save(records, bid, raw_payloads))
        finally:
            _observe_latency("cassandra_save", time.perf_counter() - start,
                             batch_id=bid, count=n)

    async def load(self, batch_id: str, *, limit: int | None = None) -> list:
        repo = self._require_ready()
        start = time.perf_counter()
        try:
            return await self._with_retry(
                lambda: repo.load(batch_id, limit=limit))
        finally:
            _observe_latency("cassandra_load", time.perf_counter() - start,
                             batch_id=batch_id)

    async def save_and_load(
        self,
        records: Sequence[Any],
        batch_id: Optional[str] = None,
        raw_payloads: Sequence[Any] | None = None,
    ) -> list:
        """Save then re-read the same batch(es); no cross-batch leakage.

        Batches larger than max_batch_size are split into per-batch-id
        chunks (one CQL partition each), and every chunk is verified
        independently. A chunk failure follows failure_policy for the
        whole call ("drop"/"return_verified" return [], "raise" (default)
        propagates); chunks are independently atomic, so an earlier chunk
        may already be stored when a later chunk fails.

        failure_policy "drop"/"return_verified" return [] instead of
        raising; "raise" (default) propagates.
        """
        recs = list(records or [])
        if not recs:
            return []
        if batch_id is not None:
            if len(recs) > self.max_batch_size:
                raise CassandraValidationError(
                    f"explicit batch {batch_id!r} holds {len(recs)} records, "
                    f"over max_batch_size {self.max_batch_size}; pass no "
                    "batch_id to let save_and_load chunk it"
                )
            return await self._save_and_load_one(recs, batch_id, raw_payloads)
        verified: list = []
        for chunk in _chunks(recs, self.max_batch_size):
            verified.extend(
                await self._save_and_load_one(chunk, new_batch_id(),
                                              raw_payloads))
        return verified

    async def _save_and_load_one(
        self,
        records: list,
        batch_id: str,
        raw_payloads: Sequence[Any] | None,
    ) -> list:
        try:
            result = await self.save(records, batch_id, raw_payloads)
        except Exception:
            if self._failure_policy in ("drop", "return_verified"):
                return []
            raise
        if result.requested == 0:
            return []
        try:
            loaded = await self.load(result.batch_id)
        except Exception:
            if self._failure_policy in ("drop", "return_verified"):
                return []
            raise
        try:
            self._verify(list(records), loaded, result)
        except Exception:
            if self._failure_policy in ("drop", "return_verified"):
                return []
            raise
        return loaded

    @staticmethod
    def _canonical(records: Sequence[Any]) -> list:
        return sorted(records, key=lambda p: (p.seq, p.message_id))

    def _verify(self, records: list, loaded: list,
                result: SaveResult) -> None:
        if len(loaded) != result.stored or result.stored != result.requested:
            raise CassandraSaveError(
                f"cassandra verify failed for batch {result.batch_id!r}: "
                f"requested {result.requested}, stored {result.stored}, "
                f"loaded {len(loaded)}"
            )
        expected = self._canonical(records)
        if len(expected) != len(loaded):
            raise CassandraSaveError(
                f"cassandra verify failed for batch {result.batch_id!r}: "
                f"requested {len(expected)}, loaded {len(loaded)}"
            )
        for want, got in zip(expected, loaded):
            if want.message_id != got.message_id or not _points_equal(
                    want, got):
                raise CassandraSaveError(
                    f"cassandra verify failed for batch {result.batch_id!r}: "
                    f"read-back differs at message {want.message_id!r}"
                )

    async def health_check(self) -> dict:
        if not self.is_initialized or self._client is None \
                or self._config is None:
            return {"status": "uninitialized", "initialized": False}
        try:
            schema = CassandraSchemaManager(self._client, self._config)
            ok = await schema.check()
        except Exception as exc:
            return {
                "status": "degraded",
                "initialized": True,
                "error": _redact(str(exc), self._secrets()),
            }
        if ok:
            return {
                "status": "healthy",
                "initialized": True,
                "keyspace": self._config.schema.keyspace,
                "consistency": self._config.connection.consistency,
                "dedup_mode": ("lwt" if self._config.storage.dedup_lwt
                               else "upsert"),
                "dedup_ttl_days": _dedup_ttl_days(self._config),
            }
        return {"status": "degraded", "initialized": True}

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


def _dedup_ttl_days(config: CassandraConfig) -> int | None:
    for table in config.schema.tables:
        if table.name == "message_dedup":
            for key, value in table.options:
                if key == "default_time_to_live":
                    try:
                        return max(0, int(value) // 86400)
                    except (TypeError, ValueError):
                        return None
    return None


def _points_equal(want: Any, got: Any) -> bool:
    try:
        if (want.stream.equipment_id != got.stream.equipment_id
                or want.stream.signal_id != got.stream.signal_id
                or want.equipment_type != got.equipment_type
                or want.event_time != got.event_time
                or want.seq != got.seq
                or want.unit != got.unit
                or want.source != got.source):
            return False
        if str(want.quality) != str(got.quality):
            return False
        return type(want.value) is type(got.value) and want.value == got.value
    except Exception:
        return False
