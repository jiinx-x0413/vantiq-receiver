"""MQTT ingest adapter — framing only (Gateway E).

Topic shape is FIVE slash-fields (review F6 correction of the 4-field
design text): ``fab/{zone}/{type}/{id}/telemetry``.

The adapter never parses JSON and never mints TelemetryPoint/seq — it
extracts the equipment-id hint (segment[3]) and the schema dialect
(MQTT5 UserProperty ``schema-dialect``), wraps the raw bytes in a
``RawGatewayMessage``, and forwards to ``submit``.

Backpressure: ``BackpressureFull`` from ``submit`` is caught, counted in
``dropped_oldest``, and swallowed so the broker callback never blocks.
Malformed envelopes (missing topic/payload, wrong segment count) are
counted in ``dropped_invalid`` and skipped without raising.
"""

import inspect
import time
from typing import Any

from app.services.gateway_ingest.types import (
    BackpressureFull,
    RawGatewayMessage,
)
from app.services.measurement import measurement as _measurement

_DEFAULT_DIALECT = "opcua_json"
_MQTT_QOS = 1
_MQTT_FILTER = "fab/#"


def _from_paho_message(msg: Any) -> dict:
    """Translate a paho MQTTMessage to the handle_message dict shape."""
    topic = getattr(msg, "topic", "")
    if isinstance(topic, (bytes, bytearray)):
        try:
            topic = bytes(topic).decode("utf-8")
        except UnicodeDecodeError:
            topic = ""
    properties: dict = {}
    props = getattr(msg, "properties", None)
    user = getattr(props, "UserProperty", None) if props is not None else None
    if isinstance(user, dict):
        properties = dict(user)
    elif isinstance(user, (list, tuple)):
        for item in user:
            try:
                key, val = item
                properties[str(key)] = val
            except (TypeError, ValueError):
                continue
    return {"topic": topic, "payload": getattr(msg, "payload", b""),
            "properties": properties, "qos": getattr(msg, "qos", 1)}


class MqttIngestAdapter:
    """Framing adapter from MQTT messages to RawGatewayMessage submit."""

    def __init__(self, client, submit, *, local_buffer_size=10000):
        self._client = client
        self._submit = submit
        self._local_buffer_size = local_buffer_size
        self.dropped_oldest = 0
        self.dropped_invalid = 0

    async def handle_message(self, msg):
        """Frame one broker message and forward it via submit."""
        started_s = time.perf_counter()
        if not isinstance(msg, dict) and hasattr(msg, "topic") \
                and hasattr(msg, "payload"):
            try:
                msg = _from_paho_message(msg)
            except Exception:
                self.dropped_invalid += 1
                return
        topic = None
        payload = None
        properties = None
        if isinstance(msg, dict):
            topic = msg.get("topic")
            payload = msg.get("payload")
            properties = msg.get("properties")

        if not isinstance(topic, str) or not isinstance(
            payload, (bytes, bytearray)
        ):
            self.dropped_invalid += 1
            return

        parts = topic.split("/")
        if (
            len(parts) != 5
            or parts[0] != "fab"
            or parts[4] != "telemetry"
            or not parts[1]
            or not parts[2]
            or not parts[3]
        ):
            self.dropped_invalid += 1
            return

        if not isinstance(properties, dict):
            properties = {}
        dialect = properties.get("schema-dialect", _DEFAULT_DIALECT)
        if not isinstance(dialect, str) or not dialect:
            dialect = _DEFAULT_DIALECT

        raw = RawGatewayMessage(
            dialect=dialect,
            equipment_id_hint=parts[3],
            received_at_ms=int(time.time() * 1000),
            payload=bytes(payload),
            protocol="mqtt",
            headers=dict(properties),
        )
        try:
            await self._submit(raw)
        except BackpressureFull:
            self.dropped_oldest += 1
            return
        _measurement().record_latency(
            stage="gateway_receive",
            seconds=time.perf_counter() - started_s,
            protocol="mqtt",
            sample_key=parts[3],
        )

    async def start(self):
        """Connect the loop, subscribe to fab/#, fail fast when down.

        Clients without loop_start (unit-test fakes) keep the legacy
        subscribe-if-possible path.
        """
        import asyncio
        import threading

        loop_start = getattr(self._client, "loop_start", None)
        if not callable(loop_start):
            try:
                subscribe = getattr(self._client, "subscribe", None)
                if callable(subscribe):
                    result = subscribe(_MQTT_FILTER)
                    if inspect.isawaitable(result):
                        await result
            except Exception:
                pass
            return
        loop = asyncio.get_running_loop()
        connected = threading.Event()

        def _on_connect(client, userdata, *args):
            try:
                client.subscribe(_MQTT_FILTER, qos=_MQTT_QOS)
            except Exception:
                pass
            connected.set()

        def _on_message(client, userdata, message):
            try:
                framed = (_from_paho_message(message)
                          if not isinstance(message, dict) else message)
            except Exception:
                return
            future = asyncio.run_coroutine_threadsafe(
                self.handle_message(framed), loop)

            def _log_error(done):
                try:
                    exc = done.exception()
                except Exception:
                    return
                if exc is not None and not isinstance(
                        exc, BackpressureFull):
                    try:
                        import logging
                        logging.getLogger(__name__).exception(
                            "mqtt message handling failed")
                    except Exception:
                        pass

            future.add_done_callback(_log_error)

        self._client.on_connect = _on_connect
        self._client.on_message = _on_message
        try:
            loop_start()
        except Exception as exc:
            raise RuntimeError(f"mqtt loop failed to start: {exc}") from exc
        ok = await asyncio.to_thread(connected.wait, 10.0)
        if not ok:
            raise RuntimeError("mqtt broker unreachable "
                               "(CONNACK timed out)")

    async def stop(self):
        """Stop the loop and disconnect; legacy clients unsubscribed."""
        for name in ("loop_stop", "disconnect"):
            fn = getattr(self._client, name, None)
            if not callable(fn):
                continue
            try:
                result = fn()
                if inspect.isawaitable(result):
                    await result
            except Exception:
                pass
        if not callable(getattr(self._client, "loop_stop", None)):
            try:
                unsubscribe = getattr(self._client, "unsubscribe", None)
                if callable(unsubscribe):
                    result = unsubscribe(_MQTT_FILTER)
                    if inspect.isawaitable(result):
                        await result
            except Exception:
                pass
