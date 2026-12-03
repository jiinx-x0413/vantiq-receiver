"""Dialect registry + opcua_json strategy (exact mapping tests demand)."""

from __future__ import annotations

from typing import Any, Dict, Optional, Protocol

from app.core.json_codec import loads as _json_loads

from app.services.gateway_ingest.normalize import (
    EQUIPMENT_ID_RE,
    SIGNAL_ID_RE,
    _MAX_UNIT_LEN,
    camel_to_snake,
    coerce_gateway_value,
    discover_vendor_a_signal,
    lower_equipment_type,
    map_status_code,
    parse_opcua_node,
    parse_source_timestamp,
    validate_unit,
)
from app.services.gateway_ingest.types import (
    DialectUnsupported,
    IdMismatch,
    NormalizeError,
    NormalizedReading,
    RawGatewayMessage,
)


class DialectStrategy(Protocol):
    dialect: str

    def normalize(self, raw: RawGatewayMessage) -> NormalizedReading:
        ...


_REGISTRY: Dict[str, DialectStrategy] = {}


def register_dialect(strategy: DialectStrategy) -> DialectStrategy:
    _REGISTRY[strategy.dialect] = strategy
    return strategy


def get_dialect(name: str) -> DialectStrategy:
    try:
        return _REGISTRY[name]
    except KeyError:
        raise DialectUnsupported(f"unsupported dialect: {name!r}") from None


def try_parse_json_object(payload: Any) -> Optional[Dict[str, Any]]:
    """Parse once; return the dict body or None (invalid/non-object)."""
    try:
        doc = _json_loads(payload)
    except Exception:
        return None
    return doc if isinstance(doc, dict) else None


def _load_body(raw: RawGatewayMessage) -> Dict[str, Any]:
    # Prefer the adapter's single-parse stash; fall back to parsing here.
    cached = getattr(raw, "decoded", None)
    if isinstance(cached, dict):
        return cached
    try:
        body = _json_loads(raw.payload)
    except Exception as exc:
        raise NormalizeError(f"payload is not valid JSON: {exc}") from exc
    if not isinstance(body, dict):
        raise NormalizeError("payload body must be a JSON object")
    return body


def _check_equipment_id(equipment_id: Any) -> str:
    if not isinstance(equipment_id, str) or not EQUIPMENT_ID_RE.match(equipment_id):
        raise NormalizeError(f"bad EquipmentId: {equipment_id!r}")
    return equipment_id


def _check_hint(raw: RawGatewayMessage, equipment_id: str) -> None:
    if raw.equipment_id_hint and raw.equipment_id_hint != equipment_id:
        raise IdMismatch(
            f"hint {raw.equipment_id_hint!r} != body {equipment_id!r}"
        )


def _check_signal_id(signal_id: Any) -> str:
    if not isinstance(signal_id, str) or not signal_id:
        raise NormalizeError(f"bad signal id: {signal_id!r}")
    if not SIGNAL_ID_RE.match(signal_id):
        raise NormalizeError(f"bad signal id: {signal_id!r}")
    return signal_id


def _clean_sender_id(value: Any) -> Optional[str]:
    if not isinstance(value, str):
        return None
    stripped = value.strip()
    return stripped or None


def _nested(body: Dict[str, Any], *keys: str) -> Dict[str, Any]:
    node: Any = body
    for key in keys:
        if not isinstance(node, dict):
            raise NormalizeError(f"{key} must be a JSON object")
        node = node.get(key)
    if not isinstance(node, dict):
        raise NormalizeError(f"{'.'.join(keys)} must be a JSON object")
    return node


class OpcuaJsonDialect:
    dialect = "opcua_json"

    def normalize(self, raw: RawGatewayMessage) -> NormalizedReading:
        body = _load_body(raw)

        equipment_id = body.get("EquipmentId")
        if not isinstance(equipment_id, str) or not EQUIPMENT_ID_RE.match(
            equipment_id
        ):
            raise NormalizeError(f"bad EquipmentId: {equipment_id!r}")
        if raw.equipment_id_hint and raw.equipment_id_hint != equipment_id:
            raise IdMismatch(
                f"hint {raw.equipment_id_hint!r} != body {equipment_id!r}"
            )

        equipment_type = body.get("EquipmentType")
        if not isinstance(equipment_type, str) or not equipment_type:
            raise NormalizeError("EquipmentType must be a non-empty str")

        node: Any = body.get("Node")
        signal_id = parse_opcua_node(node)
        value = coerce_gateway_value(node.get("Value"))
        quality = map_status_code(node.get("StatusCode"))

        # F10: unit length is enforced here, never truncated.
        if "EngineeringUnits" not in node:
            unit = ""
        else:
            unit = node.get("EngineeringUnits")
            if not isinstance(unit, str):
                raise NormalizeError("EngineeringUnits must be a str")
            if len(unit) > _MAX_UNIT_LEN:
                raise NormalizeError(
                    f"EngineeringUnits too long: {len(unit)} > {_MAX_UNIT_LEN}"
                )

        event_time_ms = parse_source_timestamp(
            node.get("SourceTimestamp"), raw.received_at_ms
        )

        # SEQ / sequence stay relay-minted. Sender MessageId is carried
        # typed for join with SmartGate send records.
        return NormalizedReading(
            equipment_id=equipment_id,
            equipment_type=equipment_type,
            signal_id=signal_id,
            value=value,
            unit=unit,
            quality=quality,
            event_time_ms=event_time_ms,
            sender_message_id=_clean_sender_id(body.get("MessageId")),
        )


register_dialect(OpcuaJsonDialect())


class VendorAFlatJsonDialect:
    dialect = "vendor_a_flat_json"

    def normalize(self, raw: RawGatewayMessage) -> NormalizedReading:
        body = _load_body(raw)
        equipment_id = _check_equipment_id(body.get("EQUIPMENT_ID"))
        _check_hint(raw, equipment_id)
        equipment_type = lower_equipment_type(body.get("EQUIPMENT_TYPE"))

        key, unit_key = discover_vendor_a_signal(body)
        signal_id = _check_signal_id(key.lower())
        value = coerce_gateway_value(body[key])
        unit = validate_unit(body.get(unit_key, ""))
        event_time_ms = parse_source_timestamp(body.get("TS_UTC"), raw.received_at_ms)

        # No status field -> UNCERTAIN; SEQ stays relay-minted.
        return NormalizedReading(
            equipment_id=equipment_id,
            equipment_type=equipment_type,
            signal_id=signal_id,
            value=value,
            unit=unit,
            quality="UNCERTAIN",
            event_time_ms=event_time_ms,
            sender_message_id=_clean_sender_id(body.get("MESSAGE_ID")),
        )


class VendorBNestedJsonDialect:
    dialect = "vendor_b_nested_json"

    def normalize(self, raw: RawGatewayMessage) -> NormalizedReading:
        body = _load_body(raw)
        equipment = _nested(body, "equipment")
        equipment_id = _check_equipment_id(equipment.get("equipmentId"))
        _check_hint(raw, equipment_id)
        equipment_type = equipment.get("equipmentType")
        if not isinstance(equipment_type, str) or not equipment_type:
            raise NormalizeError("equipment.equipmentType must be a non-empty str")

        sensor = _nested(body, "component", "sensor")
        signal_id = _check_signal_id(camel_to_snake(sensor.get("sensorId")))
        value = coerce_gateway_value(sensor.get("value"))
        unit = validate_unit(sensor.get("unit", ""))
        # SIMULATED has no Good/Bad/Uncertain spelling -> fallback UNCERTAIN.
        quality = map_status_code(sensor.get("quality"))
        event_time_ms = parse_source_timestamp(
            body.get("timestamp"), raw.received_at_ms
        )

        # sequence stays relay-minted.
        return NormalizedReading(
            equipment_id=equipment_id,
            equipment_type=equipment_type,
            signal_id=signal_id,
            value=value,
            unit=unit,
            quality=quality,
            event_time_ms=event_time_ms,
            sender_message_id=_clean_sender_id(body.get("messageId")),
        )


class SecsGemMirrorJsonDialect:
    dialect = "secs_gem_mirror_json"

    def normalize(self, raw: RawGatewayMessage) -> NormalizedReading:
        body = _load_body(raw)
        equipment_id = _check_equipment_id(body.get("EQPID"))
        _check_hint(raw, equipment_id)
        equipment_type = lower_equipment_type(body.get("MODEL"))

        sv = _nested(body, "RPT", "SV")
        # SVID kept verbatim: no catalog lookup.
        signal_id = _check_signal_id(sv.get("SVID"))
        value = coerce_gateway_value(sv.get("DVVAL"))
        unit = validate_unit(sv.get("UNITS", ""))
        quality = map_status_code(sv.get("QUALITY"))
        event_time_ms = parse_source_timestamp(
            body.get("EVENT_TIMESTAMP"), raw.received_at_ms
        )

        # CEID/RPTID stay relay-scoped.
        return NormalizedReading(
            equipment_id=equipment_id,
            equipment_type=equipment_type,
            signal_id=signal_id,
            value=value,
            unit=unit,
            quality=quality,
            event_time_ms=event_time_ms,
            sender_message_id=_clean_sender_id(body.get("POC_MESSAGE_ID")),
        )


class EdaTraceJsonDialect:
    dialect = "eda_trace_json"

    def normalize(self, raw: RawGatewayMessage) -> NormalizedReading:
        body = _load_body(raw)
        equipment = _nested(body, "equipment")
        equipment_id = _check_equipment_id(equipment.get("equipmentId"))
        _check_hint(raw, equipment_id)
        equipment_type = equipment.get("equipmentType")
        if not isinstance(equipment_type, str) or not equipment_type:
            raise NormalizeError("equipment.equipmentType must be a non-empty str")

        data_source = _nested(body, "dataSource")
        signal_id = _check_signal_id(data_source.get("signalId"))
        sample = data_source.get("sample")
        if not isinstance(sample, dict):
            raise NormalizeError("dataSource.sample must be a JSON object")
        value = coerce_gateway_value(sample.get("value"))
        unit = validate_unit(sample.get("unit", ""))
        quality = map_status_code(sample.get("quality"))
        event_time_ms = parse_source_timestamp(
            sample.get("timestamp"), raw.received_at_ms
        )

        # DCP/period fields stay relay-scoped.
        return NormalizedReading(
            equipment_id=equipment_id,
            equipment_type=equipment_type,
            signal_id=signal_id,
            value=value,
            unit=unit,
            quality=quality,
            event_time_ms=event_time_ms,
            sender_message_id=_clean_sender_id(body.get("messageId")),
        )


register_dialect(VendorAFlatJsonDialect())
register_dialect(VendorBNestedJsonDialect())
register_dialect(SecsGemMirrorJsonDialect())
register_dialect(EdaTraceJsonDialect())
