# 08 — Push ingest pipeline with pluggable persistence

## Problem

Two input modes (generate pump, gateway ingress pump) converge on one call, `RelayComposition._ingest_point` → `TransportService.publish` → `POST /api/ingest`. There is no persistence anywhere (the only precedent, `event_delivery/outbox.py`, is in-memory by design; no postgres/asyncpg/psycopg/sqlalchemy in the repo). The shape must keep normalize-then-send-to-sim as the direct, untouched path while making a future postgres `connect/save/load` a separate module enabled by a one-line composition change. The non-obvious constraint is fate-sharing: anything that runs inline on the publish path can stall both pump loops, so the sim path must be structurally incapable of waiting on the database.

## Usage (caller's view)

Composition is the only production caller. The hot path stays synchronous.

```python
# app/composition.py — startup(), after TransportService enters the stack:
from app.services.persistence.lane import PersistenceLane
from app.services.persistence.writers import NullWriter
# LATER — the one-line enablement (import line excluded from the count):
# from app.services.persistence.postgres_writer import PostgresWriter

self._persistence = PersistenceLane(writer=NullWriter())
await self._persistence.start()   # NullWriter: no task spawned, returns at once
# LATER: self._persistence = PersistenceLane(writer=PostgresWriter.from_env())
```

```python
# app/composition.py — _ingest_point, one added line at the end:
def _ingest_point(self, point: TelemetryPoint) -> None:
    self._latest.append(point)
    self._transport.publish(point)      # unchanged, sim first
    self._persistence.submit(point)     # new: sync put_nowait, drop-new, never raises
```

```python
# tests/test_persistence_lane.py — fake writer proves the contract:
class FakeWriter:
    def __init__(self): self.batches = []; self.fail_next = 0
    async def connect(self): pass
    async def write_batch(self, batch): 
        if self.fail_next: self.fail_next -= 1; raise ConnectionError("boom")
        self.batches.append(list(batch))
    async def load_since(self, since_ms, limit=100): return []
```

The type sketch below is derived from these three call sites. Where they diverge, the call sites win.

## Shape

Data structures first. The lane owns a plain `asyncio.Queue[TelemetryPoint]` — FIFO batching is what telemetry wants; the outbox's `(event_id, status)` keyed dict is the wrong container here (its `submit/drain/ack` vocabulary is borrowed, not its store). Counters live in a frozen `LaneStats` owned by the lane. `TelemetryPoint` is reused as-is for both modes, so postgres needs zero per-mode mapping. No shared mutable state between sim path and lane: the only shared value is the frozen point reference.

```mermaid
flowchart LR
    G[generate pump] --> IP[_ingest_point]
    W[gateway ingress pump] --> IP
    IP --> T[TransportService.publish<br/>sim path, unchanged]
    IP --> L[PersistenceLane.submit<br/>put_nowait / drop-new]
    L --> Q[(bounded queue)]
    Q --> WT[writer task<br/>batch + retry/backoff]
    WT --> WR[Writer: NullWriter today<br/>PostgresWriter later]
```

```python
# app/services/persistence/writers.py
from __future__ import annotations
from typing import Protocol
from app.services.telemetry.models import TelemetryPoint

class Writer(Protocol):
    async def connect(self) -> None:
        """Idempotent backend connect. Raises here -> startup fails fast."""
        raise NotImplementedError("Writer.connect: idempotent backend session")

    async def write_batch(self, batch: list[TelemetryPoint]) -> None:
        """Idempotent persist keyed by message_id (UPSERT / ON CONFLICT DO NOTHING)."""
        raise NotImplementedError("Writer.write_batch: retry-safe batch persist")

    async def load_since(self, since_ms: int, limit: int = 100) -> list[TelemetryPoint]:
        """Read back canonical points, oldest first. Audit/replay only."""
        raise NotImplementedError("Writer.load_since: rows -> TelemetryPoint")

class NullWriter:
    """Disabled-today writer. The single off-switch (no enabled flag anywhere)."""
    async def connect(self) -> None: return None
    async def write_batch(self, batch: list[TelemetryPoint]) -> None: return None
    async def load_since(self, since_ms: int, limit: int = 100) -> list[TelemetryPoint]: return []
```

```python
# app/services/persistence/lane.py
from __future__ import annotations
import asyncio
from dataclasses import dataclass

@dataclass(frozen=True, slots=True)
class LaneConfig:
    maxsize: int = 10_000
    batch_max: int = 100
    flush_interval_s: float = 0.3
    max_attempts: int = 5
    backoff_base_s: float = 0.2
    backoff_cap_s: float = 2.0
    drain_s: float = 5.0
    def __post_init__(self) -> None:
        raise NotImplementedError("LaneConfig.__post_init__: bounds >= 1, attempts >= 1")

@dataclass(frozen=True, slots=True)
class LaneStats:
    submitted: int = 0
    accepted: int = 0
    dropped_full: int = 0
    written: int = 0
    failed_batches: int = 0

class PersistenceLane:
    def __init__(self, writer, config: LaneConfig | None = None) -> None:
        raise NotImplementedError("PersistenceLane.__init__: store writer+config, create queue + counters, no I/O")

    def submit(self, point: TelemetryPoint) -> bool:
        """Fire-and-enqueue. Sync, never awaits, never raises. Full or NullWriter -> drop-new + counter."""
        raise NotImplementedError("PersistenceLane.submit: isinstance check once, put_nowait or drop")

    async def start(self) -> None:
        """Spawn the single writer task (none for NullWriter). Connect FIRST: failure raises, startup fails fast."""
        raise NotImplementedError("PersistenceLane.start: await writer.connect(), then spawn task once (idempotent)")

    async def stop(self) -> None:
        """Bounded drain within drain_s, then cancel. Never raises."""
        raise NotImplementedError("PersistenceLane.stop: flush what fits, cancel task")

    def stats(self) -> LaneStats:
        raise NotImplementedError("PersistenceLane.stats: return LaneStats copy")
```

```python
# FUTURE ONLY — app/services/persistence/postgres_writer.py (not created now)
DDL = """CREATE TABLE IF NOT EXISTS telemetry (
  message_id TEXT PRIMARY KEY, equipment_id TEXT NOT NULL, signal_id TEXT NOT NULL,
  equipment_type TEXT NOT NULL, event_time_ms BIGINT NOT NULL, seq BIGINT NOT NULL,
  value JSONB NOT NULL, unit TEXT NOT NULL DEFAULT '', quality TEXT NOT NULL,
  source TEXT NOT NULL, ingested_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE INDEX IF NOT EXISTS telemetry_event_time_idx ON telemetry (event_time_ms);"""

class PostgresWriter:
    @classmethod
    def from_env(cls) -> PostgresWriter:
        """Read POSTGRES_DSN here, inside persistence/. Settings stays untouched."""
        raise NotImplementedError("PostgresWriter.from_env: validate non-empty DSN, return unconnected writer")

    async def connect(self) -> None:
        raise NotImplementedError("PostgresWriter.connect: create pool, execute DDL, idempotent")

    async def write_batch(self, batch: list) -> None:
        raise NotImplementedError("PostgresWriter.write_batch: INSERT ... ON CONFLICT (message_id) DO NOTHING")

    async def load_since(self, since_ms: int, limit: int = 100) -> list:
        raise NotImplementedError("PostgresWriter.load_since: SELECT ... ORDER BY event_time_ms LIMIT n -> TelemetryPoint")
```

Load-bearing decisions. The lane is separate so sim delivery never awaits it — fate isolation is structural (no lock, future, or await connects the paths), per separate-before-serializing-shared-state. `connect()` runs at `start()`, not lazily in the writer task, so a bad DSN fails startup instead of surfacing late (fail-fast, grafted from the fan-out candidate). The DSN is read inside `persistence/` via `from_env()`, so enabling postgres touches no `Settings` field (grafted likewise). The single off-switch is `NullWriter` — there is no `enabled` flag, removing the two-ways-to-disable smell. Validation happens once at boundaries (`submit` isinstance check, `LaneConfig.__post_init__`); inside, types are trusted, per boundary-discipline. Writer idempotency keys on `message_id`, which both modes already mint as `{equipment}|{signal}|{boot}|{seq}`.

Interface depth is explicit: the public surface is `submit/stats/start/stop` plus the 3-method `Writer`, hiding queue depth, batching, retry/backoff, and drain policy. What stays exposed is deliberate: drop counters (operators must see durability lag) and the `TelemetryPoint` type at the boundary (the canonical form, not a new DTO).

Deliberately not done: no `persistence/` code, dependency, DDL, or migration runner now; no `PostgresSink`-style second publish path; no read-your-writes, replay-into-sim, retention, or `load` HTTP route; no reuse of `EventOutbox` as the store; no `enabled` flag; no stats merge — `telemetry_stats()` gains a `"persistence"` key only when the writer is not `NullWriter`, mirroring the existing `"gateway"`-key precedent.

## Synthesis decision

Base is the decoupled-lane candidate: only it makes sim-never-blocks-on-db structural rather than conventional, and only it keeps the sim call chain at zero added machinery. Grafted from the fan-out candidate: fail-fast `connect()` at `start()` instead of lazy connect in the writer task, and `PostgresWriter.from_env()` reading the DSN inside `persistence/` so no `Settings` edit is ever needed. Rejected: the synchronous in-caller fan-out (shared-fate hot path, sync-`publish`/async-`write` mismatch, shallow `SimSink` pass-through lengthening the sim trace) and the lane's dual-disable plus lazy-connect policy.

## Tradeoffs accepted

- We accept lossy persistence under sustained DB outage (drop-new + counters) in exchange for sim delivery never blocking.
- We accept a second bounded queue's memory (10k points default) in exchange for fault isolation.
- We accept at-least-once retries with `DO NOTHING` dedup in exchange for no exactly-once machinery, because `message_id` is already a natural idempotency key.
- We accept no offline catch-up across restarts in this step in exchange for a trivially reviewable lane; crash recovery stays refire-on-fresh-evaluation like the outbox precedent.
- We accept the `TelemetryPoint` import in `persistence/` in exchange for zero per-mode mapping; it is the shared domain type, not a wire leak.

## Alternatives considered

- Synchronous sink fan-out (`Pipeline` owning `[SimSink, PostgresSink]`, `publish` awaiting each sink) lost on interface depth and fate-sharing: it adds a queue-less inline path where every sink shares publisher latency, turns a DB incident into dropped live sim frames via gateway backpressure, and forces both pump loops to inherit DB retry budgets — while adding a `Pipeline`/`SimSink` layer over a direct wire the repo already uses. It hides less (a forwarder loop) behind more (new module + protocol + per-sink policy).
- Direct `executemany` inline in `_ingest_point` without a lane lost for the same fate-sharing reason, plus it would scatter schema mapping outside one owning module and make "disabled today" a branch instead of a constructor choice.
- Reusing `EventOutbox` verbatim as the store lost on data structure: keyed-dedup iteration is wrong for FIFO batching; only its `submit/drain/ack` vocabulary was borrowed.

## Open questions and risks

- What `maxsize`/`drain_s` values hold under simultaneous generate-tick and gateway bursts before the lane starts dropping?
- Should `LaneStats` merge into `telemetry_stats()` now or stay lane-local until enablement, and does the conditional `"persistence"` key break any stats consumer pinning exact keys?
- Is boot-epoch `message_id` uniqueness strong enough to serve as the sole SQL primary key across restarts and multi-replica futures?
- Which postgres client is allowed (asyncpg vs psycopg3), and who owns DDL migrations?
- Does `load_since` need an HTTP route, or is it audit-internal only?
- Under sustained full-queue drop, are drops counter-only or log-emitting without flooding logs?

## Next implementation step

Implement `app/services/persistence/{__init__,lane.py,writers.py}` with `NullWriter` plus `tests/test_persistence_lane.py` proving drop-new, retry, and drain against a fake writer.

---

### NEXT STAGE HANDOFF

- Build order: `writers.py` (Protocol + `NullWriter`) → `lane.py` (queue + writer task + counters) → composition wiring (construct + `start`/`stop` + one `submit` line in `_ingest_point`) → `tests/test_persistence_lane.py` (fake-writer drop/retry/drain, sim-never-awaits). `postgres_writer.py` stays uncreated until the one-line enablement.
- The seam contracts: `submit(point: TelemetryPoint) -> bool` sync/never-raises; `Writer.connect/write_batch/load_since`; `LaneConfig` validated once; `stats()` returns `LaneStats` copy; `stop()` bounded drain then cancel.
- Push-model compatibility: the swarm push proposal feeds the REST router → ingress → `_ingest_point`, so the lane automatically covers pushed traffic with zero extra wiring; generate mode is covered by the same line.
- Do not create: `Settings` postgres fields, `load` HTTP routes, migration runner, or any edit to `transport/`, `gateway_ingest/`, `data_generation/`, `telemetry/models.py`.
