"""[Gateway D. Kafka adapter] — framing only, mock-consumer compatible.

Contract (from tests/test_gateway_kafka.py):
  adapters.KafkaIngestAdapter(consumer, submit, routes)
  - consumer: Any (tests use FakeConsumer/Nop with assign(); no kafka lib)
  - submit: async def submit(raw) -> None (may raise BackpressureFull)
  - routes: from load_gateway_routes(...) with .topic_by_zone (15),
    .partitions (45 x (topic, partition)), .start_offset

Rules:
  - __init__ calls consumer.assign(list(routes.partitions)) EXACTLY once.
  - NEVER call consumer.subscribe (test fails the run if called).
  - Do NOT call seek_to_end/commit in __init__ (keep minimal).
  - Framing only: build RawGatewayMessage, NEVER import TelemetryPoint,
    NEVER mint seq.
"""

from __future__ import annotations

import inspect
import time
from typing import Any, Awaitable, Callable

from app.services.gateway_ingest.dialects import try_parse_json_object
from app.services.gateway_ingest.types import (
    BackpressureFull,
    RawGatewayMessage,
)
from app.services.measurement import measurement as _measurement


def _text(value: Any) -> Any:
    if isinstance(value, (bytes, bytearray)):
        try:
            return bytes(value).decode("utf-8")
        except UnicodeDecodeError:
            return bytes(value)
    return value


def _flatten_headers(headers: Any) -> dict:
    if not headers:
        return {}
    if isinstance(headers, dict):
        return {str(k): _text(v) for k, v in headers.items()}
    flat: dict = {}
    try:
        for item in headers:
            try:
                key, val = item
            except (TypeError, ValueError):
                continue
            flat[str(key)] = _text(val)
    except TypeError:
        return {}
    return flat


def _from_confluent_message(m: Any) -> dict:
    """Frame a confluent-kafka Message (method-style) to the dict shape."""

    def _get(name: str, default: Any = None) -> Any:
        attr = getattr(m, name, default)
        if callable(attr):
            try:
                return attr()
            except Exception:
                return default
        return attr
    topic = _get("topic", "")
    if isinstance(topic, (bytes, bytearray)):
        topic = _text(topic)
    return {
        "topic": topic,
        "key": _text(_get("key", None)),
        "headers": _flatten_headers(_get("headers", [])),
        "value": _get("value", b""),
    }


def _from_consumer_record(rec: Any) -> dict:
    """Translate a record to the handle_record dict shape.

    Dispatch: dict passthrough, confluent method-style, kafka-python
    attribute-style. Method-style is detected by callable topic/value/key.
    """
    if isinstance(rec, dict):
        return rec
    if (callable(getattr(rec, "topic", None))
            or callable(getattr(rec, "value", None))
            or callable(getattr(rec, "key", None))
            or callable(getattr(rec, "headers", None))):
        return _from_confluent_message(rec)

    headers: Any = getattr(rec, "headers", None) or []
    return {
        "topic": getattr(rec, "topic", ""),
        "key": _text(getattr(rec, "key", None)),
        "headers": _flatten_headers(headers),
        "value": getattr(rec, "value", b""),
    }


class KafkaIngestAdapter:
    """Frame Kafka records into RawGatewayMessage and submit downstream."""

    def __init__(
        self,
        consumer: Any,
        submit: Callable[[Any], Awaitable[None]],
        routes: Any,
        consume_batch_size: int = 1000,
        poll_timeout_s: float = 0.5,
    ) -> None:
        self.consumer = consumer
        self._submit = submit
        # Alias for callers that expect .submit instead of ._submit.
        self.submit = submit
        self.routes = routes
        self.consume_batch_size = int(consume_batch_size or 1000)
        self.poll_timeout_s = float(poll_timeout_s or 0.5)
        self.dropped_invalid = 0
        # Explicit assign of the 45 (topic, partition) pairs. Exactly once.
        # Never subscribe; never commit here. TopicPartition comes from
        # confluent_kafka for confluent consumers (duck-checked via
        # consume()), else kafka-python, else raw tuples for fakes.
        # seek_to_end stays best-effort guarded.
        parts: Any = list(routes.partitions)
        try:
            if hasattr(consumer, "consume"):
                from confluent_kafka import TopicPartition as _CTP

                parts = [_CTP(t, p) for t, p in routes.partitions]
            else:
                from kafka import TopicPartition

                parts = [TopicPartition(t, p) for t, p in routes.partitions]
        except ImportError:
            parts = list(routes.partitions)
        except Exception:
            parts = list(routes.partitions)
        self.consumer.assign(parts)
        # 4.1절: 시작 알림 때 partition 45개마다 끝 offset을 숫자로 조회하고
        # 그 값으로 직접 할당 (consumer group 없이).
        # OFFSET_END/AutoOffsetReset=latestだけでは Ready後に開始位置が決まり
        # 開始状態信号を取りこぼすため、ここで明示的に end を問う。
        try:
            self._assign_at_end(parts)
        except Exception:
            seek = getattr(self.consumer, "seek_to_end", None)
            if callable(seek):
                try:
                    seek(*parts)
                except Exception:
                    pass

    def _assign_at_end(self, parts: Any) -> None:
        """끝 offset 조회 후 직접 할당. 실패하면 예외 (상위에서 fallback)."""
        consumer = self.consumer
        # kafka-python: end_offsets / confluent: get_watermark_offsets
        end_fn = getattr(consumer, "end_offsets", None)
        if callable(end_fn):
            try:
                ends = end_fn(parts)
                seek_fn = getattr(consumer, "seek", None)
                if callable(seek_fn) and isinstance(ends, dict):
                    for tp, off in ends.items():
                        try:
                            seek_fn(tp, off)
                        except Exception:
                            continue
                    return
            except Exception:
                pass
        wm_fn = getattr(consumer, "get_watermark_offsets", None)
        if callable(wm_fn):
            for tp in parts:
                try:
                    _low, high = wm_fn(tp, timeout=5.0)
                    try:
                        consumer.seek(tp, high)
                    except Exception:
                        continue
                except Exception:
                    continue
            return
        raise RuntimeError("end offset query not supported")

    async def handle_record(self, rec: Any) -> None:
        """Frame one record; isolate poison; let BackpressureFull propagate."""
        if not isinstance(rec, dict):
            rec = _from_consumer_record(rec)
        started_s = time.perf_counter()
        headers = rec.get("headers") or {}
        dialect = headers.get("schema-dialect", "opcua_json") or "opcua_json"

        raw_value = rec.get("value", b"")
        if isinstance(raw_value, str):
            payload = raw_value.encode("utf-8")
        elif isinstance(raw_value, (bytes, bytearray)):
            payload = bytes(raw_value)
        else:
            # Truly bad payload type: count and skip without submitting.
            self.dropped_invalid += 1
            return

        # Single parse: stash the doc so dialects never re-parse.
        doc = try_parse_json_object(payload)
        if doc is None:
            self.dropped_invalid += 1
            return

        hint = rec.get("key")
        if not hint:
            hint = doc.get("EquipmentId")

        raw = RawGatewayMessage(
            dialect=dialect,
            equipment_id_hint=hint,
            received_at_ms=int(time.time() * 1000),
            payload=payload,
            decoded=doc,
            protocol="kafka",
            headers=dict(headers),
        )
        # BackpressureFull (if raised by submit) is NOT caught here;
        # the caller maps it to pause/resume.
        await self._submit(raw)
        _measurement().record_latency(
            stage="gateway_receive",
            seconds=time.perf_counter() - started_s,
            protocol="kafka",
            sample_key=hint or dialect,
        )

    async def handle_batch(self, records: Any) -> None:
        """Sequentially frame+submit a batch; poison isolated per record."""
        for rec in records or []:
            framed = rec if isinstance(rec, dict) else _from_consumer_record(rec)
            await self.handle_record(framed)

    async def start(self) -> None:
        """Poll assigned partitions; fail fast when the broker is down."""
        poll = getattr(self.consumer, "poll", None)
        has_real = callable(getattr(self.consumer, "assignment", None))
        has_confluent = hasattr(self.consumer, "consume")
        if has_real or has_confluent:
            await self._start_real()
            return
        if not callable(poll):
            return
        # Optional poll loop for fake consumers; tests never call start().
        import asyncio

        async def _loop() -> None:
            while True:
                res = poll(1.0)
                if inspect.isawaitable(res):
                    batch = await res
                else:
                    batch = res
                if not batch:
                    await asyncio.sleep(0.05)
                    continue
                records = batch if isinstance(batch, (list, tuple)) else [batch]
                for r in records:
                    if isinstance(r, dict):
                        await self.handle_record(r)

        self._poll_task = asyncio.create_task(_loop())

    async def _start_real(self) -> None:
        """Dispatch confluent vs kafka-python paths by duck type."""
        if hasattr(self.consumer, "consume"):
            await self._start_confluent()
            return
        await self._start_kafka_python()

    async def _start_kafka_python(self) -> None:
        """kafka-python path: metadata probe, then blocking poll in a thread.

        Readiness is a real metadata fetch (consumer.topics()), not
        bootstrap_connected(), which is False again after bootstrap
        completes. Failure raises so the outer retry wrapper retries.
        """
        import asyncio

        consumer = self.consumer
        try:
            await asyncio.to_thread(consumer.topics)
        except Exception as exc:
            raise RuntimeError(
                f"kafka broker unreachable (metadata fetch failed: {exc})"
            ) from exc

        poll_ms = int(self.poll_timeout_s * 1000) or 500

        async def _loop() -> None:
            while True:
                try:
                    batch = await asyncio.to_thread(consumer.poll, poll_ms)
                except Exception:
                    await asyncio.sleep(1.0)
                    continue
                if not batch:
                    continue
                for records in batch.values():
                    for rec in records:
                        framed = (_from_consumer_record(rec)
                                  if not isinstance(rec, dict) else rec)
                        while True:
                            try:
                                await self.handle_record(framed)
                                break
                            except BackpressureFull:
                                try:
                                    parts = list(consumer.assignment())
                                    if parts:
                                        consumer.pause(*parts)
                                except Exception:
                                    pass
                                await asyncio.sleep(0.5)
                                try:
                                    parts = list(consumer.assignment())
                                    if parts:
                                        consumer.resume(*parts)
                                except Exception:
                                    pass

        self._poll_task = asyncio.create_task(_loop())

    async def _start_confluent(self) -> None:
        """confluent-kafka path: consume(num_messages/timeout) in a thread."""
        import asyncio

        consumer = self.consumer
        try:
            await asyncio.to_thread(
                consumer.list_topics, timeout=self.poll_timeout_s)
        except Exception as exc:
            raise RuntimeError(
                f"kafka broker unreachable (metadata fetch failed: {exc})"
            ) from exc

        async def _loop() -> None:
            while True:
                try:
                    msgs = await asyncio.to_thread(
                        consumer.consume,
                        self.consume_batch_size,
                        self.poll_timeout_s,
                    )
                except Exception:
                    await asyncio.sleep(1.0)
                    continue
                if not msgs:
                    continue
                for m in msgs:
                    if m is None:
                        continue
                    try:
                        err = (m.error()
                               if callable(getattr(m, "error", None)) else None)
                    except Exception:
                        err = None
                    if err is not None:
                        continue
                    framed = _from_consumer_record(m)
                    while True:
                        try:
                            await self.handle_record(framed)
                            break
                        except BackpressureFull:
                            try:
                                parts = list(consumer.assignment())
                                if parts:
                                    consumer.pause(parts)
                            except Exception:
                                pass
                            await asyncio.sleep(0.5)
                            try:
                                parts = list(consumer.assignment())
                                if parts:
                                    consumer.resume(parts)
                            except Exception:
                                pass

        self._poll_task = asyncio.create_task(_loop())

    async def stop(self) -> None:
        """Best-effort commit/close; all guarded (FakeConsumer lacks them)."""
        task = getattr(self, "_poll_task", None)
        if task is not None:
            try:
                task.cancel()
            except Exception:
                pass
        for name in ("commit", "close"):
            fn = getattr(self.consumer, name, None)
            if not callable(fn):
                continue
            try:
                res = fn()
                if inspect.isawaitable(res):
                    await res
            except Exception:
                continue
