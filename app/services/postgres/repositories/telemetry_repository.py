"""TelemetryRepository: batch save/load of normalized telemetry.

Mapping (HANDOFF_01: Normalizer result + relay-minted seq/message_id):
- batch_id / batch_index: writer-owned framing columns (config names).
- equipment_id <- stream.equipment_id, signal_id <- stream.signal_id,
  equipment_type, event_time (epoch-ms BIGINT), seq, message_id,
  value (as-is; DB type enforces), unit, quality (-> value string),
  source.
- payload (JSONB): the full normalized point, so load() restores the
  original structure. When storage.store_raw_payload is true and the
  caller supplies raw_payloads, the raw gateway payload is embedded as
  payload["raw"] (no second JSONB column; controlled by config flag).
- created_at is server-managed (DEFAULT now()), never written by hand.

Idempotency: message_id is UNIQUE. executemany uses INSERT ...
ON CONFLICT (message_id) DO NOTHING; copy pre-checks the batch count
and converges on unique-violation races. Every save ends with a
count(*) WHERE batch_id=$1 verification inside the same transaction;
mismatch raises SaveError instead of a silent partial write.

Load: only WHERE batch_id=$1, ORDER BY from config (default
batch_index ASC), paged by load.fetch_batch_size (LIMIT/OFFSET; batches
are immutable after commit so paging is stable).
"""

from __future__ import annotations

from app.core.json_codec import dumps_str as _dumps_str
from app.core.json_codec import loads as _json_loads
from dataclasses import dataclass
from typing import Any, Sequence

from app.services.postgres.config.config_loader import PostgresConfig
from app.services.postgres.exceptions import (
    LoadError,
    PostgresError,
    SaveError,
    SaveValidationError,
)


@dataclass(frozen=True, slots=True)
class SaveResult:
    batch_id: str
    requested: int
    stored: int


def _validate_batch_id(batch_id: Any) -> str:
    if not isinstance(batch_id, str) or not batch_id.strip():
        raise ValueError("batch_id must be a non-empty str")
    return batch_id


class TelemetryRepository:
    """Batch persistence for TelemetryPoint; owned later by PostgresService."""

    def __init__(self, config: PostgresConfig, client: Any) -> None:
        self._config = config
        self._client = client

    @property
    def _columns(self) -> list[str]:
        return [c.name for c in self._config.schema.columns]

    def _fqtn(self) -> str:
        s = self._config.schema.schema_name
        t = self._config.schema.table_name
        return f'"{s}"."{t}"'

    def _insert_sql(self) -> str:
        cols = ", ".join(f'"{c}"' for c in self._columns)
        placeholders = ", ".join(f"${i + 1}" for i in range(len(self._columns)))
        return (
            f"INSERT INTO {self._fqtn()} ({cols}) VALUES ({placeholders}) "
            f"ON CONFLICT (message_id) DO NOTHING"
        )

    def _count_sql(self) -> str:
        return f"SELECT count(*) FROM {self._fqtn()} WHERE batch_id=$1"

    def _select_sql(self) -> str:
        cols = ", ".join(f'"{c}"' for c in self._columns)
        return (
            f"SELECT {cols} FROM {self._fqtn()} "
            f"WHERE batch_id=$1 ORDER BY {self._config.load.order_by} "
            f"LIMIT $2 OFFSET $3"
        )

    def _point_payload(self, point: Any, raw: Any = None) -> dict:
        from app.services.telemetry.models import TelemetryPoint

        if not isinstance(point, TelemetryPoint):
            raise SaveValidationError(
                f"records must be TelemetryPoint, got {type(point).__name__}"
            )
        payload = {
            "equipment_id": point.stream.equipment_id,
            "equipment_type": point.equipment_type,
            "signal_id": point.stream.signal_id,
            "event_time": point.event_time,
            "seq": point.seq,
            "message_id": point.message_id,
            "value": point.value,
            "unit": point.unit,
            "quality": point.quality.value
            if hasattr(point.quality, "value")
            else str(point.quality),
            "source": point.source,
        }
        if raw is not None and self._config.storage.store_raw_payload:
            payload["raw"] = self._coerce_raw(raw)
        return payload

    @staticmethod
    def _coerce_raw(raw: Any) -> Any:
        if raw is None or isinstance(raw, (str, int, float, bool, dict, list)):
            if isinstance(raw, bytes):  # pragma: no cover - defensive
                try:
                    return raw.decode("utf-8")
                except UnicodeDecodeError as exc:
                    raise SaveValidationError(
                        "raw payload bytes are not valid UTF-8"
                    ) from exc
            return raw
        if isinstance(raw, bytes):
            try:
                return raw.decode("utf-8")
            except UnicodeDecodeError as exc:
                raise SaveValidationError(
                    "raw payload bytes are not valid UTF-8"
                ) from exc
        try:
            _dumps_str(raw)
        except (TypeError, ValueError) as exc:
            raise SaveValidationError(
                f"raw payload is not JSON-serializable: {type(raw).__name__}"
            ) from exc
        return raw

    def _to_row(self, batch_id: str, index: int, point: Any,
                raw: Any = None) -> tuple:
        from app.services.telemetry.models import TelemetryPoint  # noqa: F401

        payload = self._point_payload(point, raw)
        try:
            payload_json = _dumps_str(payload)
        except (TypeError, ValueError) as exc:
            raise SaveValidationError(
                f"point at index {index} is not JSON-serializable: {exc}"
            ) from exc
        # TEXT column holds a display copy: asyncpg's text codec only
        # accepts str, so every non-str domain value is stringified here.
        # The JSONB payload keeps the exact typed value for load().
        column_value = (point.value if isinstance(point.value, str)
                        else str(point.value))
        quality = payload["quality"]
        values = {
            "batch_id": batch_id,
            "batch_index": index,
            "equipment_id": point.stream.equipment_id,
            "equipment_type": point.equipment_type,
            "signal_id": point.stream.signal_id,
            "event_time": point.event_time,
            "seq": point.seq,
            "message_id": point.message_id,
            "value": column_value,
            "unit": point.unit,
            "quality": quality,
            "source": point.source,
            "payload": payload_json,
        }
        try:
            return tuple(values[c] for c in self._columns)
        except KeyError as exc:
            raise SaveValidationError(
                f"storage column mapping missing key: {exc}"
            ) from exc

    def prepare_rows(
        self,
        records: Sequence[Any],
        batch_id: str,
        raw_payloads: Sequence[Any] | None = None,
    ) -> list[tuple]:
        """Pure CPU row build. Safe to run in a worker thread."""
        bid = _validate_batch_id(batch_id)
        recs = list(records)
        if raw_payloads is not None and len(raw_payloads) != len(recs):
            raise SaveValidationError(
                "raw_payloads length must match records length"
            )
        raws = list(raw_payloads) if raw_payloads is not None else [None] * len(recs)
        return [self._to_row(bid, i, p, r)
                for i, (p, r) in enumerate(zip(recs, raws))]

    async def persist_rows(
        self, rows: list[tuple], batch_id: str,
    ) -> SaveResult:
        """Write pre-built rows. Async I/O, stays on the event loop."""
        bid = _validate_batch_id(batch_id)
        if not rows:
            return SaveResult(batch_id=bid, requested=0, stored=0)
        strategy = self._config.storage.insert_strategy
        batch_size = self._config.storage.batch_size
        try:
            async with self._client.transaction() as tx:
                async with tx.atomic():
                    if strategy == "copy":
                        stored = await self._save_copy(tx, rows, bid)
                    else:
                        stored = await self._save_executemany(
                            tx, rows, bid, batch_size
                        )
        except (SaveError, SaveValidationError):
            raise
        except PostgresError as exc:
            raise SaveError(f"postgres save failed for batch {bid!r}: {exc}") from exc
        except Exception as exc:
            raise SaveError(
                f"postgres save failed for batch {bid!r}: {exc}"
            ) from exc
        if stored != len(rows):
            raise SaveError(
                f"postgres save verification failed for batch {bid!r}: "
                f"stored {stored} of {len(rows)} (a message_id already "
                f"stored under another batch_id also produces this)"
            )
        return SaveResult(batch_id=bid, requested=len(rows), stored=stored)

    async def save(
        self,
        records: Sequence[Any],
        batch_id: str,
        raw_payloads: Sequence[Any] | None = None,
    ) -> SaveResult:
        """Compat path: prepare on this thread, then persist."""
        rows = self.prepare_rows(records, batch_id, raw_payloads)
        return await self.persist_rows(rows, batch_id)

    async def _save_executemany(self, tx: Any, rows: list[tuple],
                                bid: str, batch_size: int) -> int:
        sql = self._insert_sql()
        for i in range(0, len(rows), batch_size):
            await tx.executemany(sql, rows[i:i + batch_size])
        return await tx.fetchval(self._count_sql(), bid)

    async def _save_copy(self, tx: Any, rows: list[tuple], bid: str) -> int:
        already = await tx.fetchval(self._count_sql(), bid)
        if already == len(rows):
            return already  # idempotent retry: nothing to do
        try:
            # NOTE: table and schema travel separately. asyncpg quotes a
            # bare table_name as one identifier, so passing the dotted
            # "telemetry.points" string addresses a (nonexistent) table
            # literally named that instead of points in telemetry.
            await tx.copy_records_to_table(
                self._config.schema.table_name,
                records=rows,
                columns=self._columns,
                schema_name=self._config.schema.schema_name,
            )
        except Exception as exc:
            lowered = str(exc).lower()
            if "unique" in lowered or "duplicate" in lowered:
                converged = await tx.fetchval(self._count_sql(), bid)
                if converged == len(rows):
                    return converged  # lost the race safely
            raise
        return await tx.fetchval(self._count_sql(), bid)

    async def load(self, batch_id: str, *, limit: int | None = None) -> list:
        from app.services.telemetry.models import Quality, StreamId, TelemetryPoint

        bid = _validate_batch_id(batch_id)
        page = self._config.load.fetch_batch_size
        timeout = self._config.load.query_timeout_seconds
        sql = self._select_sql()
        out: list = []
        offset = 0
        try:
            while True:
                rows = await self._client.fetch(sql, bid, page, offset,
                                                timeout=timeout)
                if not rows:
                    break
                for row in rows:
                    out.append(self._restore_point(row, Quality, StreamId,
                                                   TelemetryPoint))
                    if limit is not None and len(out) >= limit:
                        return out
                if len(rows) < page:
                    break
                offset += page
        except (LoadError, ValueError):
            raise
        except PostgresError as exc:
            raise LoadError(
                f"postgres load failed for batch {bid!r}: {exc}"
            ) from exc
        except Exception as exc:
            raise LoadError(
                f"postgres load failed for batch {bid!r}: {exc}"
            ) from exc
        return out

    @staticmethod
    def _restore_point(row: Any, Quality: Any, StreamId: Any,
                       TelemetryPoint: Any) -> Any:
        # The JSONB payload keeps the exact typed value; the TEXT
        # `value` column stringifies it. asyncpg Records are neither
        # dict nor tuple, so probe mapping-likes for "payload" first —
        # otherwise every numeric point comes back a string and numeric
        # rule conditions can never fire.
        raw_payload: Any = None
        found_payload = False
        if isinstance(row, dict) and "payload" in row:
            raw_payload = row["payload"]
            found_payload = True
        elif isinstance(row, (list, tuple)):
            raw_payload = row[-1]
            found_payload = True
        else:
            try:
                keys = list(row.keys())
            except Exception:
                keys = []
            if "payload" in keys:
                try:
                    raw_payload = row["payload"]
                except Exception:
                    raw_payload = None
                found_payload = raw_payload is not None
            if not found_payload:
                raw_payload = row
        try:
            data = (_json_loads(raw_payload)
                    if isinstance(raw_payload, str) else dict(raw_payload))
            return TelemetryPoint(
                stream=StreamId(equipment_id=data["equipment_id"],
                                signal_id=data["signal_id"]),
                equipment_type=data["equipment_type"],
                event_time=data["event_time"],
                seq=data["seq"],
                message_id=data["message_id"],
                value=data["value"],
                unit=data.get("unit", ""),
                quality=Quality(data.get("quality", "GOOD")),
                source=data.get("source", "gateway"),
            )
        except (ValueError, TypeError, KeyError) as exc:
            raise LoadError(
                f"stored payload cannot be restored to TelemetryPoint: {exc}"
            ) from exc
