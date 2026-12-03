"""PC5 gateway receive-log sampling (pure, no I/O)."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class GatewayLogSampling:
    """Typed sampling policy. sample_every=1 keeps every record."""

    sample_every: int

    def __post_init__(self) -> None:
        if isinstance(self.sample_every, bool) or not isinstance(
            self.sample_every, int
        ):
            raise TypeError("sample_every must be an int")
        if self.sample_every < 1:
            raise ValueError("sample_every must be >= 1")


def parse_sample_every(value: int) -> GatewayLogSampling:
    """Boundary parse for raw config values. Rejects bool and int < 1."""
    return GatewayLogSampling(sample_every=value)


def should_write(seq: int, sample_every: int) -> bool:
    """True when this 0-based seq is kept. sample_every=1 keeps all."""
    return seq % sample_every == 0
