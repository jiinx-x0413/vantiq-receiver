"""Gateway ingest shared types: wire envelope, normalized reading, errors."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Literal, NewType, Optional, Union

Dialect = Literal[
    "opcua_json",
    "vendor_a_flat_json",
    "vendor_b_nested_json",
    "secs_gem_mirror_json",
    "eda_trace_json",
]
QualityWire = Literal["GOOD", "BAD", "UNCERTAIN"]

GatewayMessageId = NewType("GatewayMessageId", str)
EquipmentId = NewType("EquipmentId", str)
SignalId = NewType("SignalId", str)

GatewayValue = Union[float, int, str, bool]


class GatewayError(Exception):
    """Base for all gateway-ingest failures (normalize/dialect/backpressure)."""


class NormalizeError(GatewayError):
    """Payload parsed but failed canonical mapping/validation."""


class DialectUnsupported(GatewayError):
    """No registered strategy for the requested dialect."""


class IdMismatch(GatewayError):
    """Edge hint id != body EquipmentId (no silent priority)."""


class BackpressureFull(GatewayError):
    """Ingress queue full at submit time (caller maps to 429/drop-oldest)."""


class GatewayDependencyError(GatewayError):
    """Client library missing. Never retried: reinstall, don't wait."""


class GatewayInactive(GatewayError):
    """Edge got traffic while gateway mode inactive (caller maps to 503)."""


@dataclass(frozen=True, slots=True)
class RawGatewayMessage:
    """Framing-only edge envelope. Adapters never build TelemetryPoint."""

    dialect: str
    equipment_id_hint: str
    received_at_ms: int
    payload: bytes
    # Single-parse stash: adapters fill this once; dialects reuse it.
    # payload stays authoritative and readable.
    decoded: Optional[dict] = field(default=None, repr=False, compare=False)
    # Ingress protocol that framed this envelope: one of
    # "kafka" | "mqtt" | "rest" | "vantiq". Adapters set it; the
    # ingress service falls back to its own protocol when absent so
    # every point downstream carries a single attributable protocol.
    protocol: Optional[str] = field(default=None, repr=False, compare=False)
    # 4.4절 헤더 보존: run-id / X-Run-Id, schema-dialect 등 원본 헤더.
    headers: Optional[dict] = field(default=None, repr=False, compare=False)


@dataclass(frozen=True, slots=True)
class NormalizedReading:
    """Canonical reading; seq/message_id are relay-minted downstream."""

    equipment_id: str
    equipment_type: str
    signal_id: str
    value: GatewayValue
    unit: str
    quality: str  # QualityWire: "GOOD" | "BAD" | "UNCERTAIN"
    event_time_ms: int
    sender_message_id: Optional[str] = field(default=None, repr=False)
