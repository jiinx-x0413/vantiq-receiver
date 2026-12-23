"""Single bounded sink: all adapters converge here -> publish(TelemetryPoint)."""

from __future__ import annotations

import asyncio
import inspect
import time
from collections import OrderedDict
from typing import Any, Dict, Optional, Protocol, Tuple

from app.services.gateway_ingest.dialects import get_dialect
from app.services.gateway_ingest.types import (
    BackpressureFull,
    GatewayError,
    RawGatewayMessage,
)
from app.services.telemetry.models import Quality, StreamId, TelemetryPoint


class SourceAdapter(Protocol):
    async def start(self) -> None:
        ...

    async def stop(self) -> None:
        ...


class GatewayIngressService:
    """Bounded single-queue ingress with relay-minted seq and dedup-before-seq."""

    DEDUP_CAP = 1000000

    def __init__(
        self,
        *,
        publish: Any,
        epoch_base: int,
        config: Any = None,
        queue_maxsize: int = 10000,
        protocol: str = "gateway",
    ) -> None:
        self._publish = publish
        self._boot = int(epoch_base)
        self._config = config
        # Single attributable ingress protocol for every point minted
        # here ("kafka" | "mqtt" | "rest" | "vantiq"). Raw envelopes
        # carry their own protocol; this is the fallback and the lane
        # label so mixed lanes can never blur into one SRC again.
        self._protocol = str(protocol or "gateway")
        self._queue: asyncio.Queue = asyncio.Queue(maxsize=queue_maxsize)
        self._seq: Dict[Tuple[str, str], int] = {}
        self._seen_content: OrderedDict = OrderedDict()
        self._seen_sender_ids: OrderedDict = OrderedDict()
        self._lock = asyncio.Lock()
        self._pump_task: Optional[asyncio.Task] = None
        self.dropped_invalid = 0
        self.dedup_hit = 0
        self.published = 0
        self.publish_errors = 0

    async def start(self) -> None:
        if self._pump_task is None or self._pump_task.done():
            self._pump_task = asyncio.create_task(
                self._pump(), name="gateway-ingress-pump"
            )

    async def stop(self) -> None:
        task, self._pump_task = self._pump_task, None
        if task is not None:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        # Graceful shutdown: process leftovers synchronously, never drop.
        while True:
            try:
                raw = self._queue.get_nowait()
            except asyncio.QueueEmpty:
                break
            try:
                await self._process(raw)
            finally:
                try:
                    self._queue.task_done()
                except ValueError:
                    pass

    async def submit(self, raw: RawGatewayMessage) -> None:
        try:
            self._queue.put_nowait(raw)
        except asyncio.QueueFull:
            raise BackpressureFull("ingress queue full") from None

    @property
    def queue_depth(self) -> int:
        """Current queued-raw count (read-only observability)."""
        try:
            return int(self._queue.qsize())
        except Exception:
            return 0

    async def drain_for_test(self, timeout_s: float = 5.0) -> None:
        deadline = time.monotonic() + timeout_s
        while True:
            if self._queue.empty():
                await asyncio.sleep(0.02)
                if self._queue.empty():
                    return
            else:
                await asyncio.sleep(0.005)
            if time.monotonic() > deadline:
                return

    async def _pump(self) -> None:
        while True:
            raw = await self._queue.get()
            try:
                await self._process(raw)
            except asyncio.CancelledError:
                raise
            except Exception:
                pass
            finally:
                try:
                    self._queue.task_done()
                except ValueError:
                    pass

    async def _process(self, raw: RawGatewayMessage) -> None:
        try:
            strategy = get_dialect(raw.dialect)
        except GatewayError:
            self.dropped_invalid += 1
            return
        try:
            reading = strategy.normalize(raw)
        except GatewayError:
            self.dropped_invalid += 1
            return

        # DEDUP-BEFORE-SEQ. Sender ID wins when present, scoped by
        # stream so one placeholder across equipment never collapses.
        stream = (reading.equipment_id, reading.signal_id)
        sender_id = reading.sender_message_id
        async with self._lock:
            if sender_id is not None:
                key = (raw.dialect, reading.equipment_id,
                       reading.signal_id, sender_id)
                if key in self._seen_sender_ids:
                    self.dedup_hit += 1
                    self._seen_sender_ids.move_to_end(key)
                    try:
                        from app.services.measurement import (
                            measurement as _m)

                        _m().record_filter("dedup")
                    except Exception:
                        pass
                    return
                self._seen_sender_ids[key] = None
                while len(self._seen_sender_ids) > self.DEDUP_CAP:
                    self._seen_sender_ids.popitem(last=False)
            else:
                content = (raw.dialect, raw.equipment_id_hint,
                           bytes(raw.payload))
                if content in self._seen_content:
                    self.dedup_hit += 1
                    self._seen_content.move_to_end(content)
                    try:
                        from app.services.measurement import (
                            measurement as _m)

                        _m().record_filter("dedup")
                    except Exception:
                        pass
                    return
                self._seen_content[content] = None
                while len(self._seen_content) > self.DEDUP_CAP:
                    self._seen_content.popitem(last=False)
            seq = self._seq.get(stream, 0)
            self._seq[stream] = seq + 1

        if sender_id is not None:
            point_message_id = sender_id
        else:
            point_message_id = (
                f"{reading.equipment_id}|{reading.signal_id}"
                f"|{self._boot}|{seq}"
            )
        point = TelemetryPoint(
            stream=StreamId(
                equipment_id=reading.equipment_id,
                signal_id=reading.signal_id,
            ),
            equipment_type=reading.equipment_type,
            event_time=int(reading.event_time_ms),
            seq=seq,
            message_id=point_message_id,
            value=reading.value,
            unit=reading.unit,
            quality=Quality(reading.quality),
            source=getattr(raw, "protocol", None) or self._protocol,
        )
        try:
            result = self._publish(point)
            if inspect.isawaitable(result):
                await result
            self.published += 1
        except Exception:
            self.publish_errors += 1
