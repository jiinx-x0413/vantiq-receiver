"""Persistence writer slot: NullWriter today, PostgresWriter later."""

from __future__ import annotations

from typing import Protocol

from app.services.telemetry.models import TelemetryPoint


class Writer(Protocol):
    """Durable-write slot behind the persistence lane.

    All methods are async. write_batch is retry-safe by contract:
    retrying the same batch keyed by TelemetryPoint.message_id converges.
    """

    async def connect(self) -> None:
        """Establish the backend session. Idempotent."""
        raise NotImplementedError

    async def write_batch(self, batch: list[TelemetryPoint]) -> None:
        """Persist one batch. Raise on failure; the lane retries."""
        raise NotImplementedError

    async def load_since(self, since_ms: int,
                         limit: int = 100) -> list[TelemetryPoint]:
        """Read back canonical points, oldest first. Audit/replay only."""
        raise NotImplementedError


class NullWriter:
    """Disabled-today writer. The single off-switch (no enabled flag)."""

    async def connect(self) -> None:
        return None

    async def write_batch(self, batch: list[TelemetryPoint]) -> None:
        return None

    async def load_since(self, since_ms: int,
                         limit: int = 100) -> list[TelemetryPoint]:
        return []
