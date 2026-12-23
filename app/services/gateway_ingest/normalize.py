"""Pure helpers for gateway normalization (no I/O, no clocks)."""

from __future__ import annotations

import re
from datetime import datetime, timezone
from typing import Any

from app.services.gateway_ingest.types import NormalizeError

EQUIPMENT_ID_RE = re.compile(r"^[A-Z][A-Z0-9_]*_\d{3}$")
SIGNAL_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]*$")

_MAX_UNIT_LEN = 32

VENDOR_A_RESERVED_KEYS = frozenset({
    "SOURCE_VENDOR",
    "MODEL",
    "EQUIPMENT_ID",
    "EQUIPMENT_TYPE",
    "PROCESS_ZONE",
    "TS_UTC",
    "MESSAGE_ID",
    "SEQ",
})


def camel_to_snake(name: Any) -> str:
    """Convert lowerCamel sensorId to snake_case (vendor_b)."""
    if not isinstance(name, str) or not name:
        raise NormalizeError(f"bad camelCase name: {name!r}")
    step1 = re.sub(r"(.)([A-Z][a-z]+)", r"\1_\2", name)
    step2 = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", step1)
    return step2.lower()


def lower_equipment_type(value: Any) -> str:
    """Lowercase an UPPER equipment-type/model field (vendor_a MODEL)."""
    if not isinstance(value, str) or not value:
        raise NormalizeError(f"bad equipment type: {value!r}")
    lowered = value.lower()
    if not lowered:
        raise NormalizeError(f"bad equipment type: {value!r}")
    return lowered


def discover_vendor_a_signal(body: Any) -> tuple[str, str]:
    """Find the single KEY / KEY_UNIT pair in a flat vendor_a body."""
    if not isinstance(body, dict):
        raise NormalizeError("vendor_a body must be a JSON object")
    candidates = [
        key
        for key in body
        if key not in VENDOR_A_RESERVED_KEYS and not key.endswith("_UNIT")
    ]
    pairs = [(key, key + "_UNIT") for key in candidates if key + "_UNIT" in body]
    if len(pairs) != 1:
        raise NormalizeError(
            f"vendor_a must carry exactly one signal KEY/KEY_UNIT pair, found {len(pairs)}"
        )
    return pairs[0]


def validate_unit(unit: Any) -> str:
    """Require str unit within length limit (missing key -> caller passes "")."""
    if not isinstance(unit, str):
        raise NormalizeError("unit must be a str")
    if len(unit) > _MAX_UNIT_LEN:
        raise NormalizeError(f"unit too long: {len(unit)} > {_MAX_UNIT_LEN}")
    return unit


def parse_opcua_node(node: Any) -> str:
    """Validate the opcua_json Node object; return its SignalId."""
    if not isinstance(node, dict):
        raise NormalizeError("Node must be a JSON object")
    signal_id = node.get("SignalId")
    if not isinstance(signal_id, str) or not signal_id:
        raise NormalizeError("Node.SignalId is required")
    if not SIGNAL_ID_RE.match(signal_id):
        raise NormalizeError(f"bad SignalId: {signal_id!r}")
    return signal_id


def map_status_code(code: Any) -> str:
    """Map OPC-UA StatusCode to wire quality. Unknown -> UNCERTAIN (never BAD)."""
    text = code.strip().lower() if isinstance(code, str) else ""
    if text == "good":
        return "GOOD"
    if text == "bad":
        return "BAD"
    if text == "uncertain":
        return "UNCERTAIN"
    return "UNCERTAIN"


def coerce_gateway_value(value: Any) -> Any:
    """Reject null values; falsy-but-present values (False, 0, "") survive."""
    if value is None:
        raise NormalizeError("Value must never be null (missing data)")
    if isinstance(value, bool):
        return value
    if isinstance(value, (float, int, str)):
        return value
    raise NormalizeError(f"bad Value type: {type(value).__name__}")


from functools import lru_cache as _lru_cache


@_lru_cache(maxsize=65536)
def _iso_text_to_ms(text: str) -> Optional[int]:
    try:
        t = text
        if t.endswith(("Z", "z")):
            t = t[:-1] + "+00:00"
        moment = datetime.fromisoformat(t)
        if moment.tzinfo is None:
            moment = moment.replace(tzinfo=timezone.utc)
        return int(moment.timestamp() * 1000)
    except (ValueError, TypeError, OverflowError, OSError):
        return None


def parse_source_timestamp(value: Any, fallback_ms: int) -> int:
    """Parse an RFC3339 SourceTimestamp to epoch-ms; fallback on failure."""
    try:
        if isinstance(value, bool):
            raise ValueError("bool is not a timestamp")
        if isinstance(value, (int, float)):
            return int(value)
        if isinstance(value, str) and value.strip():
            parsed = _iso_text_to_ms(value.strip())
            if parsed is not None:
                return parsed
    except (ValueError, TypeError, OverflowError):
        pass
    return int(fallback_ms)
