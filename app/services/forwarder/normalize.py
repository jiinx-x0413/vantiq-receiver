"""Format projection only — no judging, no bundling, no state.

Three projections, all lossless w.r.t. their input samples:
- opcua/vendor signal body -> one sim ingest message (gateway
  dialect strategies do the field mapping; failures return None
  and the caller counts them as DLQ),
- fab report body -> one ingest message per sample (Samples[]
  expanded at PeriodStart+offset, Late[] kept as-is),
- fab judge/defined event -> one sim STEP-3 envelope (the same
  projection the sim pull plane used; PC3 already judged these).
"""

from __future__ import annotations

import datetime
from functools import lru_cache
from typing import Any, Callable, Mapping, Optional

_SEVERITY_ALIAS = {"WARNING": "WARN", "CRITICAL": "FAULT",
                   "WARN": "WARN", "FAULT": "FAULT", "INFO": "INFO"}


@lru_cache(maxsize=65536)
def _iso_ms(ms: int) -> str:
    dt = datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)
    dt = dt + datetime.timedelta(milliseconds=int(ms))
    return dt.isoformat(timespec="milliseconds").replace("+00:00", "Z")


@lru_cache(maxsize=65536)
def _parse_ms(text: Any) -> Optional[int]:
    try:
        dt = datetime.datetime.fromisoformat(
            str(text).replace("Z", "+00:00"))
    except Exception:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=datetime.timezone.utc)
    return int(dt.timestamp() * 1000)


def _canonical_ms_z(text: Any) -> bool:
    """True iff text is a valid YYYY-MM-DDTHH:MM:SS.mmmZ timestamp."""
    if not isinstance(text, str) or len(text) != 24:
        return False
    if (text[4] != "-" or text[7] != "-" or text[10] != "T"
            or text[13] != ":" or text[16] != ":" or text[19] != "."
            or text[23] != "Z"):
        return False
    try:
        year = int(text[0:4]); month = int(text[5:7]); day = int(text[8:10])
        hour = int(text[11:13]); minute = int(text[14:16]); second = int(text[17:19])
        int(text[20:23])
    except ValueError:
        return False
    if not (1 <= month <= 12 and hour < 24 and minute < 60 and second < 60):
        return False
    leap = year % 4 == 0 and (year % 100 != 0 or year % 400 == 0)
    dim = (31, 29 if leap else 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31)
    return 1 <= day <= dim[month - 1]


def _dialect_of(headers: Optional[Mapping]) -> str:
    try:
        for key, value in (headers or {}).items():
            if str(key).lower() in ("schema-dialect", "x-schema-dialect"):
                return str(value)
    except Exception:
        pass
    return "opcua_json"


def _fast_opcua_message(body, headers, protocol, next_seq):
    """표준 opcua_json 형상 전용 빠른 경로. 조건이 하나라도 어긋나면
    None을 돌려줘 일반 경로(방어 검증 포함)가 처리하게 한다."""
    from app.services.gateway_ingest.normalize import (
        EQUIPMENT_ID_RE, SIGNAL_ID_RE)

    if _dialect_of(headers) != "opcua_json":
        return None
    node = body.get("Node")
    if not isinstance(node, Mapping):
        return None
    equipment_id = body.get("EquipmentId")
    if not isinstance(equipment_id, str) or not EQUIPMENT_ID_RE.match(equipment_id):
        return None
    equipment_type = body.get("EquipmentType")
    if not isinstance(equipment_type, str) or not equipment_type:
        return None
    signal_id = node.get("SignalId")
    if not isinstance(signal_id, str) or not signal_id or not SIGNAL_ID_RE.match(signal_id):
        return None
    value = node.get("Value")
    if value is None or not isinstance(value, (bool, int, float, str)):
        return None
    if "EngineeringUnits" not in node:
        unit = ""
    else:
        unit = node.get("EngineeringUnits")
        if not isinstance(unit, str) or len(unit) > _MAX_UNIT_LEN:
            return None
    ts = node.get("SourceTimestamp")
    if not _canonical_ms_z(ts):
        return None
    code = node.get("StatusCode")
    text = code.strip().lower() if isinstance(code, str) else ""
    quality = "GOOD" if text == "good" else ("BAD" if text == "bad" else "UNCERTAIN")
    raw_mid = body.get("MessageId")
    sender_id = raw_mid.strip() if isinstance(raw_mid, str) and raw_mid.strip() else None
    if sender_id:
        message_id = sender_id
    else:
        message_id = f"{equipment_id}:{signal_id}:{next_seq(equipment_id, signal_id)}"
    return {
        "message_id": message_id,
        "equipment_id": equipment_id,
        "equipment_type": equipment_type,
        "signal_id": signal_id,
        "value": value,
        "unit": unit,
        "quality": quality,
        "event_time": ts,
        "sequence": next_seq(equipment_id, signal_id),
        "source": "RECEIVER2",
    }


def signal_to_message(body: Any, headers: Optional[Mapping],
                      protocol: str,
                      next_seq: Callable[[str, str], int]) -> Optional[dict]:
    """One telemetry body -> sim ingest message, or None (DLQ)."""
    try:
        if not isinstance(body, Mapping):
            return None
        fast = _fast_opcua_message(body, headers, protocol, next_seq)
        if fast is not None:
            return fast
        from app.services.gateway_ingest.dialects import get_dialect
        from app.services.gateway_ingest.types import RawGatewayMessage

        raw = RawGatewayMessage(
            dialect=_dialect_of(headers),
            equipment_id_hint=str(body.get("EquipmentId") or ""),
            received_at_ms=int(datetime.datetime.now(
                datetime.timezone.utc).timestamp() * 1000),
            payload=b"",
            decoded=dict(body),
            protocol=str(protocol or "").lower() or None,
            headers=dict(headers or {}),
        )
        reading = get_dialect(raw.dialect).normalize(raw)
        equipment_id = str(reading.equipment_id)
        signal_id = str(reading.signal_id)
        return {
            "message_id": (str(reading.sender_message_id)
                           if reading.sender_message_id
                           else f"{equipment_id}:{signal_id}:"
                                f"{next_seq(equipment_id, signal_id)}"),
            "equipment_id": equipment_id,
            "equipment_type": str(reading.equipment_type),
            "signal_id": signal_id,
            "value": reading.value,
            "unit": str(reading.unit or ""),
            "quality": str(reading.quality or "UNCERTAIN"),
            "event_time": _iso_ms(int(reading.event_time_ms)),
            "sequence": next_seq(equipment_id, signal_id),
            "source": "RECEIVER2",
        }
    except Exception:
        return None


def reading_to_message(reading: Any,
                       next_seq: Callable[[str, str], int]) -> Optional[dict]:
    """Gateway fallback reading -> sim ingest message, or None."""
    try:
        equipment_id = str(getattr(reading, "equipment_id", "") or "")
        signal_id = str(getattr(reading, "signal_id", "") or "")
        if not equipment_id or not signal_id:
            return None
        seq = next_seq(equipment_id, signal_id)
        sender_id = getattr(reading, "sender_message_id", None)
        return {
            "message_id": (str(sender_id) if sender_id
                           else f"{equipment_id}:{signal_id}:{seq}"),
            "equipment_id": equipment_id,
            "equipment_type": str(
                getattr(reading, "equipment_type", "") or ""),
            "signal_id": signal_id,
            "value": getattr(reading, "value"),
            "unit": str(getattr(reading, "unit", "") or ""),
            "quality": str(getattr(reading, "quality", "") or "UNCERTAIN"),
            "event_time": _iso_ms(int(
                getattr(reading, "event_time_ms", 0) or 0)),
            "sequence": seq,
            "source": "RECEIVER2",
        }
    except Exception:
        return None


import re as _re

_SIGNAL_ID_RE = _re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]*$")
_MAX_UNIT_LEN = 32


def _report_value_ok(value: Any) -> bool:
    # Mirrors the sim ingest rejection that would poison a whole batch
    # (null value / bad signal id / overlong unit): DLQ the report here
    # instead of forwarding a batch the sim will 400 forever.
    return value is not None


def report_to_messages(body: Any,
                       next_seq: Callable[[str, str], int]) -> Optional[list]:
    """fab report -> one ingest message per sample (nothing collapsed)."""
    try:
        if not isinstance(body, Mapping):
            return None
        equipment_id = str(body.get("EquipmentId") or "")
        equipment_type = str(body.get("EquipmentType") or "")
        message_id = str(body.get("MessageId") or "")
        start_ms = _parse_ms(body.get("PeriodStart"))
        signals = body.get("Signals")
        if (not equipment_id or not equipment_type or start_ms is None
                or not isinstance(signals, list)):
            return None
        zone = str(body.get("ProcessZone") or "")
        out = []
        for sig in signals:
            if not isinstance(sig, Mapping):
                return None
            signal_id = str(sig.get("SignalId") or "")
            unit = str(sig.get("Unit") or "")
            if not signal_id or not _SIGNAL_ID_RE.match(signal_id):
                return None
            if len(unit) > _MAX_UNIT_LEN:
                return None
            samples = sig.get("Samples") or []
            for idx, pair in enumerate(samples):
                if not (isinstance(pair, (list, tuple)) and len(pair) >= 2):
                    return None
                offset, value = pair[0], pair[1]
                if type(offset) is not int or not 0 <= offset < 1000:
                    return None
                if not _report_value_ok(value):
                    return None
                out.append({
                    "message_id": f"{message_id}:{signal_id}:{offset}",
                    "equipment_id": equipment_id,
                    "equipment_type": equipment_type,
                    "signal_id": signal_id,
                    "value": value,
                    "unit": unit,
                    "quality": "GOOD",
                    "event_time": _iso_ms(start_ms + offset),
                    "sequence": next_seq(equipment_id, signal_id),
                    "source": "RECEIVER2",
                    "zone": zone,
                })
        for idx, late in enumerate(body.get("Late") or []):
            if not isinstance(late, Mapping):
                return None
            signal_id = str(late.get("SignalId") or "")
            ts = str(late.get("SourceTimestamp") or "")
            if (not signal_id or not _SIGNAL_ID_RE.match(signal_id)
                    or _parse_ms(ts) is None
                    or not _report_value_ok(late.get("Value"))):
                return None
            out.append({
                "message_id": f"{message_id}:{signal_id}:late:{idx}",
                "equipment_id": equipment_id,
                "equipment_type": equipment_type,
                "signal_id": signal_id,
                "value": late.get("Value"),
                "unit": "",
                "quality": "GOOD",
                "event_time": ts,
                "sequence": next_seq(equipment_id, signal_id),
                "source": "RECEIVER2",
                "zone": zone,
            })
        return out
    except Exception:
        return None


def _action_pairs(raw: Mapping) -> tuple:
    actions = []
    try:
        for item in raw.get("Action") or []:
            if isinstance(item, Mapping) and item.get("Code"):
                actions.append({"code": str(item.get("Code")),
                                "text": str(item.get("Text") or "")})
    except Exception:
        return [], []
    return ([a["code"] for a in actions],
            [a["text"] for a in actions if a["text"]])


def event_to_envelope(raw: Any) -> Optional[dict]:
    """fab judge/defined event -> sim STEP-3 envelope, or None."""
    try:
        if not isinstance(raw, Mapping):
            return None
        typ = str(raw.get("Type") or "")
        codes, texts = _action_pairs(raw)
        evidence: dict = {
            "sourceType": typ,
            "schemaDialect": str(raw.get("SchemaDialect") or ""),
            "runId": str(raw.get("RunId") or ""),
            "actions": [{"code": c} for c in codes],
        }
        if typ == "judge_event":
            rule = str(raw.get("RuleId") or "")
            equipment_id = str(raw.get("CauseEquipmentId") or "")
            equipment_type = str(raw.get("CauseEquipmentType") or "")
            state = str(raw.get("State") or "").upper()
            if state == "RAISED":
                status = "ACTIVE"
            elif state == "CLEARED":
                status = "CLEARED"
            else:
                return None
            source_ts = str(raw.get("DecidingTime") or "")
            affected = raw.get("AffectedEquipmentIds") or []
            evidence["affectedEquipmentIds"] = [
                str(u) for u in affected if u] if isinstance(
                    affected, (list, tuple)) else []
            evidence["reason"] = str(raw.get("Reason") or "")
            evidence["ruleKind"] = str(raw.get("RuleKind") or "")
        elif typ == "defined_event":
            rule = str(raw.get("EventKind") or "")
            equipment_id = str(raw.get("EquipmentId") or "")
            equipment_type = str(raw.get("EquipmentType") or "")
            status = "CLEARED" if "CLEAR_ALARM" in codes else "ACTIVE"
            source_ts = str(raw.get("SourceTimestamp") or "")
            evidence["signalId"] = str(raw.get("SignalId") or "")
            evidence["value"] = raw.get("Value")
        else:
            return None
        severity = _SEVERITY_ALIAS.get(str(raw.get("Severity") or "").upper())
        detected = str(raw.get("DetectedAt") or source_ts or "")
        if (severity is None or not rule.strip()
                or not equipment_id.strip() or not source_ts.strip()
                or not detected.strip()):
            return None
        event_id = str(raw.get("EventId") or "").strip() or ":".join(
            ["receiver2", rule, equipment_id, source_ts])
        return {
            "schema_version": "1.0",
            "event_id": event_id,
            "event_type": rule,
            "event_status": status,
            "equipment_id": equipment_id,
            "equipment_type": equipment_type.strip() or "unknown",
            "process_zone": str(raw.get("ProcessZone") or ""),
            "policy_id": "receiver2",
            "rule_id": rule,
            "severity": severity,
            "source_timestamp_utc": source_ts,
            "detected_at_utc": detected,
            "description": texts[0] if texts else f"{rule} {status}",
            "evidence": evidence,
            "correlation_id": event_id,
        }
    except Exception:
        return None
