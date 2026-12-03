"""Decoupled persistence lane: fire-and-enqueue side copy of the sim path.

The sim path (TransportService.publish) never awaits this lane. submit()
is sync and never raises; a bounded queue plus a single batch-writer task
absorbs bursts, retries with backoff, and drops new arrivals when full.
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from typing import Any, Optional

from app.services.persistence.writers import NullWriter
from app.services.telemetry.models import TelemetryPoint

_SENTINEL: Any = object()


@dataclass(frozen=True, slots=True)
class LaneConfig:
    """Validated once at construction; trusted verbatim inside."""

    maxsize: int = 10_000
    batch_max: int = 100
    flush_interval_s: float = 0.3
    max_attempts: int = 5
    backoff_base_s: float = 0.2
    backoff_cap_s: float = 2.0
    drain_s: float = 5.0

    def __post_init__(self) -> None:
        if isinstance(self.maxsize, bool) or not isinstance(self.maxsize,
                                                             int):
            raise ValueError("maxsize must be an int")
        if isinstance(self.batch_max, bool) or not isinstance(
                self.batch_max, int):
            raise ValueError("batch_max must be an int")
        if self.maxsize < 1 or self.batch_max < 1:
            raise ValueError("maxsize and batch_max must be >= 1")
        for name in ("flush_interval_s", "backoff_base_s", "backoff_cap_s",
                     "drain_s"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(
                    value, (int, float)):
                raise ValueError(f"{name} must be numeric")
        if self.backoff_base_s < 0 or self.backoff_cap_s < 0:
            raise ValueError("backoff bounds must be >= 0")
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be >= 1")
        if self.drain_s < 0:
            raise ValueError("drain_s must be >= 0")


@dataclass(frozen=True, slots=True)
class LaneStats:
    """Monotonic counters; submitted == accepted + dropped_full."""

    submitted: int = 0
    accepted: int = 0
    dropped_full: int = 0
    written: int = 0
    failed_batches: int = 0


class PersistenceLane:
    """Single owner of the side queue, writer task, and counters."""

    def __init__(self, writer: Any,
                 config: Optional[LaneConfig] = None) -> None:
        self._writer = writer
        self._config = config if config is not None else LaneConfig()
        self._queue: asyncio.Queue = asyncio.Queue(
            maxsize=self._config.maxsize)
        self._task: Optional[asyncio.Task] = None
        self._submitted = 0
        self._accepted = 0
        self._dropped_full = 0
        self._written = 0
        self._failed_batches = 0

    @property
    def queue_depth(self) -> int:
        try:
            return int(self._queue.qsize())
        except Exception:
            return 0

    def submit(self, point: Any) -> bool:
        """Enqueue one point. Sync, never awaits, never raises."""
        self._submitted += 1
        if isinstance(self._writer, NullWriter):
            self._dropped_full += 1
            return False
        if not isinstance(point, TelemetryPoint):
            self._dropped_full += 1
            return False
        try:
            self._queue.put_nowait(point)
        except asyncio.QueueFull:
            self._dropped_full += 1
            return False
        self._accepted += 1
        return True

    async def start(self) -> None:
        """Connect, then spawn the single writer task. Idempotent."""
        if self._task is not None and not self._task.done():
            return
        if isinstance(self._writer, NullWriter):
            return
        await self._writer.connect()
        self._task = asyncio.create_task(self._writer_loop(),
                                         name="persistence-writer")

    async def stop(self) -> None:
        """Bounded drain within drain_s total, then cancel. Never raises."""
        task, self._task = self._task, None
        if task is None:
            return
        deadline = time.monotonic() + max(0.0, float(self._config.drain_s))
        try:
            timeout = max(0.0, deadline - time.monotonic())
            await asyncio.wait_for(self._queue.put(_SENTINEL),
                                   timeout=timeout)
        except (asyncio.TimeoutError, TimeoutError):
            pass
        except Exception:
            pass
        try:
            timeout = max(0.0, deadline - time.monotonic())
            await asyncio.wait_for(task, timeout=timeout)
        except (asyncio.TimeoutError, TimeoutError):
            pass
        except asyncio.CancelledError:
            pass
        except Exception:
            pass
        finally:
            if not task.done():
                task.cancel()
                try:
                    await task
                except (asyncio.CancelledError, Exception):
                    pass

    async def load_since(self, since_ms: int,
                         limit: int = 100) -> list:
        """Read back canonical points. Delegates to the writer."""
        return await self._writer.load_since(since_ms, limit)

    def stats(self) -> LaneStats:
        return LaneStats(submitted=self._submitted,
                         accepted=self._accepted,
                         dropped_full=self._dropped_full,
                         written=self._written,
                         failed_batches=self._failed_batches)

    def _mark_done(self) -> None:
        try:
            self._queue.task_done()
        except ValueError:
            pass

    async def _writer_loop(self) -> None:
        while True:
            try:
                first = await self._queue.get()
            except asyncio.CancelledError:
                raise
            if first is _SENTINEL:
                self._mark_done()
                return
            batch = [first]
            saw_sentinel = False
            while len(batch) < self._config.batch_max:
                try:
                    item = self._queue.get_nowait()
                except asyncio.QueueEmpty:
                    break
                self._mark_done()
                if item is _SENTINEL:
                    saw_sentinel = True
                    break
                batch.append(item)
            try:
                await self._write_with_retry(batch)
            finally:
                self._mark_done()
            if saw_sentinel:
                return

    async def _write_with_retry(self, batch: list) -> None:
        attempts = max(1, int(self._config.max_attempts))
        backoff = float(self._config.backoff_base_s)
        cap = float(self._config.backoff_cap_s)
        for attempt in range(1, attempts + 1):
            try:
                await self._writer.write_batch(batch)
            except asyncio.CancelledError:
                raise
            except Exception:
                if attempt >= attempts:
                    self._failed_batches += 1
                    return
                try:
                    await asyncio.sleep(min(backoff, cap))
                except asyncio.CancelledError:
                    self._failed_batches += 1
                    raise
                backoff = min(backoff * 2.0, cap) if backoff > 0 else 0.0
                continue
            self._written += len(batch)
            return
