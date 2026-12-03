"""TelemetryRepository: batch save/load of normalized telemetry.

Mirrors app/services/postgres/repositories/telemetry_repository.py
(CQL edition). Column names, order, and table names come from the
validated config; the loader guarantees the domain-role columns exist.

Mapping:
- batch_id / batch_index: writer-owned framing columns. Rows are stored
  in canonical order (seq, message_id) so a batch always reads back in a
  deterministic order regardless of submit order, and a same-batch retry
  converges onto the same cells without read-before-write.
- equipment_id <- stream.equipment_id, signal_id <- stream.signal_id,
  equipment_type, event_time (epoch-ms), seq, message_id, value (typed
  in payload, display copy in value_text), unit, quality, source.
- payload (TEXT): canonical JSON of the full normalized point, so load()
  restores the original structure. No second JSON column.

Idempotency: dedup is claimed per message_id before the point insert.
A claim that loses finds out whether the winner is this same batch
(retry: re-insert, converges, including orphan claims whose row was
never written) or another batch (redelivery: skip, counted as
not-stored). Every save ends with a write-ACK count check; mismatch
raises instead of a silent partial write.

Load: single-partition read (WHERE batch_id = ?), clustering order is
the write order, driver paging handles transport chunking. No COUNT(*),
no LIMIT/OFFSET over the table.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Sequence

from app.services.cassandra.config.config_loader import (
    CassandraConfig,
    TableConfig,
)
from app.services.cassandra.errors import (
    CassandraError,
    CassandraLoadError,
    CassandraSaveError,
    CassandraValidationError,
)
from app.services.storage_protocol import SaveResult


class _Unsupported:
    """Sentinel: the session predates the `sel_dedup` statement."""

    _instance = None

    def __new__(cls) -> "_Unsupported":
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __repr__(self) -> str:  # pragma: no cover - debugging aid
        return "_UNSUPPORTED"


_UNSUPPORTED = _Unsupported()


def _validate_batch_id(batch_id: Any) -> str:
    if not isinstance(batch_id, str) or not batch_id.strip():
        raise ValueError("batch_id must be a non-empty str")
    return batch_id


def _point_payload(point: Any) -> dict:
    from app.services.telemetry.models import TelemetryPoint

    if not isinstance(point, TelemetryPoint):
        raise CassandraValidationError(
            f"records must be TelemetryPoint, got {type(point).__name__}"
        )
    quality = point.quality
    quality_value = (quality.value if hasattr(quality, "value")
                     else str(quality))
    return {
        "equipment_id": point.stream.equipment_id,
        "equipment_type": point.equipment_type,
        "signal_id": point.stream.signal_id,
        "event_time": point.event_time,
        "seq": point.seq,
        "message_id": point.message_id,
        "value": point.value,
        "unit": point.unit,
        "quality": quality_value,
        "source": point.source,
    }


@dataclass(frozen=True, slots=True)
class CassandraRow:
    """One prepared point write: canonical position plus payload."""

    batch_id: str
    batch_index: int
    message_id: str
    columns: tuple
    payload_json: str


class TelemetryRepository:
    """Batch persistence for TelemetryPoint over a session-like client."""

    #: Domain-role columns every points table must define (validated).
    _POINT_ROLES = ("batch_id", "batch_index", "message_id", "payload")

    def __init__(self, config: CassandraConfig, client: Any) -> None:
        if not isinstance(config, CassandraConfig):
            raise CassandraValidationError(
                "TelemetryRepository needs a CassandraConfig; "
                f"got {type(config).__name__}"
            )
        if client is None:
            raise CassandraValidationError(
                "TelemetryRepository needs a client"
            )
        self._config = config
        self._client = client
        tables = {t.name: t for t in config.schema.tables}
        points = next(
            (t for t in config.schema.tables if "payload" in t.column_names()),
            None,
        )
        dedup = next(
            (t for t in config.schema.tables if "first_seen" in t.column_names()),
            None,
        )
        if points is None or dedup is None:
            raise CassandraValidationError(
                "cassandra config schema must define a points table "
                f"(with {list(self._POINT_ROLES)}) and a message_dedup table; "
                f"got tables={sorted(tables)}"
            )
        self._points: TableConfig = points
        self._dedup: TableConfig = dedup
        missing = [c for c in self._POINT_ROLES
                   if c not in self._points.column_names()]
        if missing:
            raise CassandraValidationError(
                f"points table {points.name!r} is missing role columns: "
                f"{missing}"
            )
        if "message_id" not in dedup.column_names() \
                or "batch_id" not in dedup.column_names():
            raise CassandraValidationError(
                f"dedup table {dedup.name!r} must define message_id and "
                "batch_id columns"
            )
        self._columns = self._points.column_names()
        self._payload_index = self._columns.index("payload")
        self._message_index = self._columns.index("message_id")
        self._batch_id_index = self._columns.index("batch_id")

    @property
    def _max_batch_size(self) -> int:
        return max(1, int(self._config.storage.batch_size))

    @property
    def _dedup_lwt(self) -> bool:
        return bool(self._config.storage.dedup_lwt)

    def prepare_rows(
        self,
        records: Sequence[Any],
        batch_id: str,
        raw_payloads: Sequence[Any] | None = None,
    ) -> list[CassandraRow]:
        """Pure CPU row build. Safe to run in a worker thread."""
        from app.core.json_codec import dumps_str as _dumps_str

        bid = _validate_batch_id(batch_id)
        recs = list(records)
        if raw_payloads is not None:
            # No caller passes raws today and there is no second JSON
            # column; dropping them silently would be data loss. Reject
            # loudly until a raw-payload policy is designed.
            raise CassandraValidationError(
                "raw_payloads are not supported by the cassandra backend"
            )
        if len(recs) > self._max_batch_size:
            raise CassandraValidationError(
                f"batch of {len(recs)} exceeds max_batch_size "
                f"{self._max_batch_size}"
            )
        ordered = sorted(recs, key=lambda p: (p.seq, p.message_id))
        rows: list[CassandraRow] = []
        for index, point in enumerate(ordered):
            payload = _point_payload(point)
            try:
                payload_json = _dumps_str(payload)
            except (TypeError, ValueError) as exc:
                raise CassandraValidationError(
                    f"point at index {index} is not JSON-serializable: {exc}"
                ) from exc
            values = {
                "batch_id": bid,
                "batch_index": index,
                "payload": payload_json,
                "equipment_id": payload["equipment_id"],
                "equipment_type": payload["equipment_type"],
                "signal_id": payload["signal_id"],
                "event_time": payload["event_time"],
                "seq": payload["seq"],
                "message_id": payload["message_id"],
                "value_text": (point.value if isinstance(point.value, str)
                               else str(point.value)),
                "unit": payload["unit"],
                "quality": payload["quality"],
                "source": payload["source"],
            }
            try:
                columns = tuple(values[name] for name in self._columns)
            except KeyError as exc:
                raise CassandraValidationError(
                    f"storage column mapping missing key: {exc}"
                ) from exc
            rows.append(CassandraRow(
                batch_id=bid,
                batch_index=index,
                message_id=payload["message_id"],
                columns=columns,
                payload_json=payload_json,
            ))
        return rows

    async def persist_rows(
        self, rows: list[CassandraRow], batch_id: str,
    ) -> SaveResult:
        """Write pre-built rows. Async I/O, stays on the event loop.

        Dedup claims run concurrently (bounded by the client), inserts
        run concurrently after. Rows skipped by dedup lower `stored`
        without raising: the skip is a policy input, and the service
        verify step decides fail-closed. Claimed-but-unacked rows raise.
        """
        bid = _validate_batch_id(batch_id)
        rows = list(rows)
        if not rows:
            return SaveResult(batch_id=bid, requested=0, stored=0)
        try:
            if self._dedup_lwt:
                claimed = await self._claim_all(rows, bid)
            else:
                # Explicit weakening (documented): plain upserts, no
                # cross-batch dedup. Same-batch retry still converges
                # because cells are overwritten deterministically.
                claimed = list(rows)
            results = []
            if claimed:
                stmts = [("ins_point", row.columns) for row in claimed]
                results = await self._client.execute_concurrent(stmts)
            acked = sum(1 for result in results
                        if self._is_applied(result, conditional=False))
            if acked != len(claimed):
                raise CassandraSaveError(
                    f"cassandra save failed for batch {bid!r}: "
                    f"acked {acked} of {len(claimed)} claimed writes"
                )
            stored = acked
        except CassandraValidationError:
            raise
        except CassandraError:
            raise
        except Exception as exc:
            raise CassandraSaveError(
                f"cassandra save failed for batch {bid!r}: {exc}"
            ) from exc
        # Dedup-skipped rows lower `stored` without raising: the skip is a
        # policy input, and the service verify step decides fail-closed.
        return SaveResult(batch_id=bid, requested=len(rows), stored=stored)

    async def _claim_all(self, rows: list[CassandraRow],
                         bid: str) -> list[CassandraRow]:
        """Claim every row concurrently; resolve losers once per batch."""
        now = datetime.now(timezone.utc)
        stmts = [("claim_dedup", (row.message_id, bid, now)) for row in rows]
        try:
            verdicts = await self._client.execute_concurrent(stmts)
        except CassandraError:
            raise
        except Exception as exc:
            raise CassandraSaveError(
                f"cassandra dedup claim failed for batch {bid!r}: {exc}"
            ) from exc
        claimed: list[CassandraRow] = []
        losers: list[CassandraRow] = []
        for row, verdict in zip(rows, verdicts):
            if self._is_applied(verdict, conditional=True):
                claimed.append(row)
            else:
                losers.append(row)
        if not losers:
            return claimed
        present = await self._batch_message_ids(bid)
        for row in losers:
            owner = await self._fetch_dedup_owner(row.message_id)
            if owner is _UNSUPPORTED:
                if row.message_id in present:
                    claimed.append(row)
            elif owner == bid:
                # Winner is this batch (retry, or an orphan claim whose
                # row was never written): re-insert converges.
                claimed.append(row)
            # else: foreign winner, or no visible owner — skip. The skip
            # lowers `stored` and the service verify fails closed.
        return claimed

    async def _batch_message_ids(self, batch_id: str) -> set:
        """One read per contested batch, not per contested row."""
        try:
            existing = await self._client.fetch_batch(batch_id)
        except CassandraError:
            raise
        except Exception as exc:
            raise CassandraSaveError(
                f"cassandra ownership check failed for batch "
                f"{batch_id!r}: {exc}"
            ) from exc
        return {mid for record in (existing or [])
                if (mid := self._record_message_id(record)) is not None}

    @staticmethod
    def _is_applied(result: Any, *, conditional: bool) -> bool:
        """Interpret a write verdict. Fail closed on indeterminate LWT.

        The driver reports conditional writes as `was_applied`
        (ResultSet) or an `[applied]` column (Row); the asyncio bridge
        surfaces rows as a plain list, so a bare list means "look at the
        first row".
        `conditional=False` (plain inserts): absence of any signal means
        the write was acknowledged.
        """
        verdict = TelemetryRepository._applied_of(result)
        if isinstance(verdict, bool):
            return verdict
        return not conditional

    @staticmethod
    def _applied_of(result: Any) -> Any:
        """Extract an applied boolean, or None when there is no signal."""
        if result is None:
            return None
        if isinstance(result, dict):
            if "[applied]" in result:
                return result["[applied]"]
            if "applied" in result:
                return result["applied"]
            return None
        fields = getattr(result, "_fields", None)
        if isinstance(result, (list, tuple)) and fields is None \
                and len(result) > 0:
            return TelemetryRepository._applied_of(result[0])
        for accessor in ("[applied]", "applied", "was_applied"):
            try:
                value = result[accessor] if accessor.startswith("[") \
                    else getattr(result, accessor)
            except Exception:
                continue
            if isinstance(value, bool):
                return value
        return None

    async def _fetch_dedup_owner(self, message_id: str) -> Any:
        """Return the batch_id holding the dedup claim, or _UNSUPPORTED.

        Doubles that predate the `sel_dedup` statement raise "unknown
        prepared statement"; the caller then falls back to the legacy
        same-batch membership check.
        """
        try:
            result = await self._client.execute_prepared(
                "sel_dedup", (message_id,))
        except Exception as exc:
            if "unknown prepared statement" in str(exc).lower():
                return _UNSUPPORTED
            raise
        if result is None:
            return None
        if isinstance(result, dict):
            return result.get("batch_id")
        if isinstance(result, list):
            if len(result) == 0:
                return None
            result = result[0]
            if result is None:
                return None
            if isinstance(result, dict):
                return result.get("batch_id")
        elif isinstance(result, tuple) and \
                getattr(result, "_fields", None) is None:
            if len(result) == 0:
                return None
            result = result[0]
            if result is None:
                return None
            if isinstance(result, dict):
                return result.get("batch_id")
        owner = getattr(result, "batch_id", None)
        if owner is not None:
            return owner
        try:
            return result[0]
        except Exception:
            return None

    @staticmethod
    def _record_message_id(record: Any) -> Any:
        if isinstance(record, dict):
            payload = record.get("payload", record)
            if isinstance(payload, dict):
                return payload.get("message_id")
            return record.get("message_id")
        if isinstance(record, str):
            try:
                from app.core.json_codec import loads as _json_loads

                data = _json_loads(record)
                if isinstance(data, dict):
                    return data.get("message_id")
            except Exception:
                return None
            return None
        named = getattr(record, "message_id", None)
        if named is not None:
            return named
        payload = getattr(record, "payload", None)
        if isinstance(payload, dict):
            return payload.get("message_id")
        if isinstance(payload, str):
            try:
                from app.core.json_codec import loads as _json_loads

                data = _json_loads(payload)
                if isinstance(data, dict):
                    return data.get("message_id")
            except Exception:
                return None
        return None

    async def save(
        self,
        records: Sequence[Any],
        batch_id: str,
        raw_payloads: Sequence[Any] | None = None,
    ) -> SaveResult:
        """Compat path: prepare on this thread, then persist."""
        rows = self.prepare_rows(records, batch_id, raw_payloads)
        return await self.persist_rows(rows, batch_id)

    async def load(self, batch_id: str, *, limit: int | None = None) -> list:
        from app.services.telemetry.models import Quality, StreamId, TelemetryPoint

        bid = _validate_batch_id(batch_id)
        try:
            records = await self._client.fetch_batch(
                bid, limit=limit,
                timeout_s=self._config.load.query_timeout_seconds)
        except CassandraError as exc:
            raise CassandraLoadError(
                f"cassandra load failed for batch {bid!r}: {exc}"
            ) from exc
        except Exception as exc:
            raise CassandraLoadError(
                f"cassandra load failed for batch {bid!r}: {exc}"
            ) from exc
        out: list = []
        for record in records or []:
            out.append(self._restore_point(record, Quality, StreamId,
                                           TelemetryPoint))
            if limit is not None and len(out) >= limit:
                break
        return out

    def _restore_point(self, record: Any, Quality: Any, StreamId: Any,
                       TelemetryPoint: Any) -> Any:
        from app.core.json_codec import loads as _json_loads

        raw_payload: Any = None
        if isinstance(record, dict) and "payload" in record:
            raw_payload = record["payload"]
        elif isinstance(record, str):
            raw_payload = record
        else:
            named = getattr(record, "payload", None)
            if isinstance(named, str) or isinstance(named, dict):
                raw_payload = named
            elif isinstance(record, (list, tuple)) and record:
                idx = self._payload_index
                raw_payload = (record[idx]
                               if len(record) > idx else record[-1])
            else:
                raw_payload = record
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
            raise CassandraLoadError(
                f"stored payload cannot be restored to TelemetryPoint: {exc}"
            ) from exc
