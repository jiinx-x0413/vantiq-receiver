"""Relay measurement adapter: existing code calls these, never privates."""

from __future__ import annotations


def _field(point, *names):
    """First present attribute (or mapping key); None when absent."""
    for name in names:
        try:
            value = getattr(point, name, None)
        except Exception:
            value = None
        if value is not None:
            return value
        try:
            value = point.get(name)
        except Exception:
            value = None
        if value is not None:
            return value
    return None


def extract_receive_fields(point) -> dict:
    """Pull measurement fields from a telemetry point without touching it.

    equipment_id/signal_id/sequence ride along when the point carries
    them (stream object or flat mapping). bytes_in stays None: no layer
    here knows the wire size, and unmeasured is null, never 0.
    """
    try:
        stream = getattr(point, "stream", None)
    except Exception:
        stream = None
    equipment_id = _field(stream, "equipment_id")
    if equipment_id is None:
        equipment_id = _field(point, "equipment_id")
    signal_id = _field(stream, "signal_id")
    if signal_id is None:
        signal_id = _field(point, "signal_id")
    proto = _field(point, "protocol", "source")
    if isinstance(proto, str):
        proto = proto.strip().lower() or None
        if proto == "gateway":
            proto = None
        elif proto == "mock":
            proto = "mock"
        elif proto not in ("kafka", "mqtt", "rest", "vantiq"):
            proto = None
    else:
        proto = None
    return {"message_id": _field(point, "message_id"),
            "equipment_id": equipment_id,
            "equipment_type": _field(point, "equipment_type"),
            "signal_id": signal_id,
            "event_time": _field(point, "event_time"),
            "sequence": _field(point, "seq", "sequence"),
            "protocol": proto,
            "bytes_in": None}


class RelayMeasurementAdapter:
    """Glue between Relay hot paths and the facade. No policy lives here."""

    def __init__(self, facade=None) -> None:
        from .facade import measurement

        self._facade = facade or measurement()

    def on_ingest_point(self, point) -> None:
        fields = extract_receive_fields(point)
        self._facade.record_receive(**fields)
        try:
            self._facade.record_equipment_seen(fields.get("equipment_id"))
        except Exception:
            pass
        try:
            from app.services.measurement.required import (
                get_default_catalog)
            catalog = get_default_catalog()
            etype = fields.get("equipment_type")
            sid = fields.get("signal_id")
            if etype and sid and catalog.matches(etype, sid) is not None:
                self._facade.record_required("delivered")
        except Exception:
            pass

    def on_pump_tick(self) -> bool:
        """Production-loop hook: offer the 1s aggregate record.

        Call once per pump tick (e.g. composition._pump_loop). The
        facade self-gates to at most one agg per second and emits
        counters only -- percentiles are never averaged here.
        Returns True when an agg record was offered.
        """
        try:
            return bool(self._facade.maybe_agg())
        except Exception:
            return False

    def on_send_result(self, *, sent: int = 0, failed: int = 0, outcome: str) -> None:
        self._facade.record_send(sent=sent, failed=failed, outcome=outcome)

    def on_retry(self, count: int) -> None:
        self._facade.record_send(retried=count, outcome="retry")
