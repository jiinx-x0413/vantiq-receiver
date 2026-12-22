"""Batched Postgres persist for the hot path (gateway single points).

Collects points into batches of `max_batch` or `max_wait_ms` windows and
persists each batch with one `save_and_load` round-trip (atomic batch +
verified re-read), then forwards only verified rows. Fail-closed is kept:
a failed batch is counted as dropped, never forwarded, exactly like the
per-point path it replaces.

Poison isolation: a validation failure falls back to per-point persists
so one bad record cannot sink its 999 neighbours.
"""

from __future__ import annotations

import asyncio
import time
from typing import Any, Callable


class BatchedSaver:
    """Single-owner buffer + timer. All calls happen on the event loop."""

    def __init__(
        self,
        pg: Any,
        forward: Callable[[Any], None],
        *,
        max_batch: int = 1000,
        max_wait_ms: int = 100,
    ) -> None:
        self._pg = pg
        self._forward = forward
        self._max_batch = max(1, int(max_batch))
        self._max_wait_s = max(0.001, float(max_wait_ms) / 1000.0)
        self._buffer: list = []
        self._task: asyncio.Task | None = None
        self._stopped = False
        self.submitted = 0
        self.forwarded = 0
        self.dropped = 0
        self.batches = 0

    def submit(self, point: Any) -> None:
        """Buffer one point. Sync, never raises, never blocks."""
        self.submitted += 1
        self._buffer.append(point)

    async def start(self) -> None:
        """Spawn the timer flush task. Idempotent."""
        if self._task is None or self._task.done():
            self._stopped = False
            self._task = asyncio.create_task(
                self._timer_loop(), name="postgres-batch-saver")

    async def stop(self) -> None:
        """Stop the timer. Buffered points stay until drain()."""
        self._stopped = True
        task, self._task = self._task, None
        if task is not None:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    async def drain(self) -> None:
        """Flush leftovers now. Bounded by buffer size, no timer wait."""
        await self.flush_now()

    def stats(self) -> dict:
        return {"submitted": self.submitted, "forwarded": self.forwarded,
                "dropped": self.dropped, "batches": self.batches,
                "buffered": len(self._buffer)}

    async def _timer_loop(self) -> None:
        while not self._stopped:
            try:
                await asyncio.sleep(self._max_wait_s)
            except asyncio.CancelledError:
                break
            if self._stopped:
                break
            try:
                await self.flush_now()
            except asyncio.CancelledError:
                raise
            except Exception:
                pass

    async def flush_now(self) -> None:
        """Persist buffered points in max_batch chunks, forward verified."""
        while self._buffer:
            batch = self._buffer[:self._max_batch]
            del self._buffer[:len(batch)]
            await self._persist_batch(batch)

    async def _persist_batch(self, batch: list) -> None:
        """Save, re-read the batch, forward the recorded values.

        Gateway contract: what is saved is re-read, and the recorded
        values go downstream. The re-read also keeps the postgres_load
        stage measured on healthy runs. Skips and failures fall back to
        _persist_fallback (stored subset only).
        """
        from app.services.postgres.postgres_service import new_batch_id

        self.batches += 1
        bid = new_batch_id()
        try:
            # Row build is pure CPU: run it beside the loop so receives
            # and sends keep moving while a batch is assembled.
            rows = await asyncio.to_thread(
                self._pg.prepare_rows, batch, bid)
        except Exception as exc:
            from app.services.postgres.exceptions import (
                SaveValidationError,
            )

            if isinstance(exc, SaveValidationError) or _is_validation_error(exc):
                # One poison record must not sink 999 neighbours.
                # The name check keeps this backend-neutral: any storage
                # backend signals poison input from prepare_rows with a
                # *ValidationError (PG SaveValidationError,
                # CassandraValidationError). No backend import here on
                # purpose, so neither backend can leak into the other.
                await self._persist_one_by_one(batch)
                return
            await self._persist_fallback(batch, bid)
            return
        try:
            result = await self._pg.persist_rows(rows, bid)
        except Exception:
            await self._persist_fallback(batch, bid)
            return
        try:
            requested = int(getattr(result, "requested", len(batch)))
            stored = int(getattr(result, "stored", 0))
        except (TypeError, ValueError):
            await self._persist_fallback(batch, bid)
            return
        if stored == requested:
            # Gateway contract: every stored batch is re-read and the
            # recorded values (not the pre-save originals) go downstream.
            # The re-read also feeds the postgres_load stage measurement,
            # so a healthy run measures load on every batch, not never.
            try:
                verified = await self._pg.load(bid)
            except Exception:
                await self._persist_fallback(batch, bid)
                return
            rows = list(verified) if verified else []
            if rows:
                for row in rows:
                    try:
                        self._forward(row)
                    except Exception:
                        self.dropped += 1
                        continue
                    self.forwarded += 1
                return
            await self._persist_fallback(batch, bid)
            return
        await self._persist_fallback(batch, bid)

    async def _persist_one_by_one(self, batch: list) -> None:
        """Poison isolation: retry each point alone (rare slow path)."""
        for point in batch:
            try:
                verified = await self._pg.save_and_load([point])
            except Exception:
                self.dropped += 1
                continue
            if verified:
                for row in verified:
                    try:
                        self._forward(row)
                    except Exception:
                        self.dropped += 1
                        continue
                    self.forwarded += 1
            else:
                self.dropped += 1

    async def _persist_fallback(self, batch: list, bid: str) -> None:
        """Batch failed: forward whatever the DB actually stored."""
        try:
            stored = await self._pg.load(bid)
        except Exception:
            await self._forward_or_drop(batch)
            return
        if not stored:
            await self._forward_or_drop(batch)
            return
        kept = {getattr(p, "message_id", None) for p in stored}
        for point in batch:
            if getattr(point, "message_id", None) in kept:
                try:
                    self._forward(point)
                except Exception:
                    self.dropped += 1
                    continue
                self.forwarded += 1
            else:
                self.dropped += 1

    async def _forward_or_drop(self, batch: list) -> None:
        """Total DB failure: honor fail-open flag, else drop (as before)."""
        try:
            fail_open = bool(self._pg.allow_forward_without_db)
        except Exception:
            fail_open = False
        if not fail_open:
            self.dropped += len(batch)
            return
        for point in batch:
            try:
                self._forward(point)
            except Exception:
                self.dropped += 1
                continue
            self.forwarded += 1


def _is_validation_error(exc: BaseException) -> bool:
    """Backend-neutral poison check: *ValidationError from prepare_rows.

    prepare_rows is specified pure-CPU validation on every backend, so a
    class name ending in ValidationError means "this point is poison,
    isolate it" regardless of which backend raised it.
    """
    return type(exc).__name__.endswith("ValidationError")


def _shard_key(point: Any, shards: int) -> int:
    """Stable shard per equipment: same equipment never splits order."""
    try:
        stream = getattr(point, "stream", None)
        equipment_id = getattr(stream, "equipment_id", None)
        if equipment_id is None:
            equipment_id = getattr(point, "equipment_id", "")
        import hashlib

        digest = hashlib.md5(str(equipment_id).encode("utf-8"),
                             usedforsecurity=False).digest()
        return int.from_bytes(digest[:4], "big") % shards
    except Exception:
        return 0


class ShardedSaver:
    """N BatchedSavers behind hash routing. Same wire behavior per shard.

    Parallel flushes multiply persist throughput; per-equipment order is
    kept because one equipment always lands on one shard.
    """

    def __init__(
        self,
        pg: Any,
        forward: Callable[[Any], None],
        *,
        shards: int = 4,
        max_batch: int = 1000,
        max_wait_ms: int = 100,
    ) -> None:
        count = max(1, int(shards))
        self._shards = [
            BatchedSaver(pg, forward, max_batch=max_batch,
                         max_wait_ms=max_wait_ms)
            for _ in range(count)
        ]

    def submit(self, point: Any) -> None:
        self._shards[_shard_key(point, len(self._shards))].submit(point)

    async def start(self) -> None:
        for saver in self._shards:
            await saver.start()

    async def stop(self) -> None:
        for saver in self._shards:
            await saver.stop()

    async def drain(self) -> None:
        for saver in self._shards:
            await saver.drain()

    def stats(self) -> dict:
        total = {"submitted": 0, "forwarded": 0, "dropped": 0,
                 "batches": 0, "buffered": 0}
        for saver in self._shards:
            for key, value in saver.stats().items():
                total[key] += value
        return total
