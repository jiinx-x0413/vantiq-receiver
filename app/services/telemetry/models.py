"""Telemetry domain models — pure business types, no I/O, no wire imports."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Union


class Quality(str, Enum):
    """Point quality flag. BAD points carry anomaly/off-normal data, never None."""

    GOOD = "GOOD"
    BAD = "BAD"
    UNCERTAIN = "UNCERTAIN"


@dataclass(frozen=True, slots=True)
class StreamId:
    """Unique identity of one signal stream."""

    equipment_id: str
    signal_id: str

    def __post_init__(self) -> None:
        if not isinstance(self.equipment_id, str) or not self.equipment_id:
            raise ValueError("equipment_id must be a non-empty str")
        if not isinstance(self.signal_id, str) or not self.signal_id:
            raise ValueError("signal_id must be a non-empty str")


_VALUE_TYPES = (float, int, str, bool)


@dataclass(frozen=True, slots=True)
class TelemetryPoint:
    """One immutable normalized telemetry emission.

    value is NEVER None — missing data must use Quality.BAD with a sentinel
    value instead. seq is monotonic per stream starting at 0.
    """

    stream: StreamId
    equipment_type: str
    event_time: int
    seq: int
    message_id: str
    value: Union[float, int, str, bool]
    unit: str = ""
    quality: Quality = Quality.GOOD
    source: str = "MOCK"

    def __post_init__(self) -> None:
        if not isinstance(self.stream, StreamId):
            raise TypeError("stream must be a StreamId")
        if not isinstance(self.equipment_type, str) or not self.equipment_type:
            raise ValueError("equipment_type must be a non-empty str")
        if isinstance(self.event_time, bool) or not isinstance(self.event_time, int):
            raise TypeError("event_time must be an int epoch-ms")
        if self.event_time < 0:
            raise ValueError("event_time must be >= 0")
        if isinstance(self.seq, bool) or not isinstance(self.seq, int):
            raise TypeError("seq must be an int")
        if self.seq < 0:
            raise ValueError("seq must be >= 0")
        if not isinstance(self.message_id, str) or not self.message_id:
            raise ValueError("message_id must be a non-empty str")
        if self.value is None:
            raise ValueError("value must never be None (use Quality.BAD instead)")
        if not isinstance(self.value, _VALUE_TYPES):
            raise TypeError(
                f"value must be float|int|str|bool, got {type(self.value).__name__}"
            )
        if not isinstance(self.unit, str):
            raise TypeError("unit must be a str")
        quality = self.quality
        if not isinstance(quality, Quality):
            try:
                quality = Quality(quality)
            except ValueError:
                raise ValueError(
                    f"quality must be one of {[q.value for q in Quality]}"
                ) from None
            object.__setattr__(self, "quality", quality)
        if not isinstance(self.source, str) or not self.source:
            raise ValueError("source must be a non-empty str")
