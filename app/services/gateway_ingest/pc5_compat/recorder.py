"""PC5 gateway receive log. Counts every record, writes only sampled rows."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Mapping

from app.services.gateway_ingest.pc5_compat.sampling import (
    GatewayLogSampling,
    should_write,
)


def build_receive_row(
    *,
    recv_time: str,
    protocol: str,
    where: str,
    message_id: str | None,
    equipment_id: str,
    signal_id: str,
) -> dict:
    """Build the PC5 receive row joined with SmartGate send records."""
    return {
        "recv_time": recv_time,
        "protocol": protocol,
        "where": where,
        "message_id": message_id,
        "equipment_id": equipment_id,
        "signal_id": signal_id,
    }


class GatewayReceiveLogRecorder:
    """Append-only JSONL recorder with full counters and sampled writes.

    Rows are PC5 receive rows shaped as recv_time, protocol, where,
    message_id, equipment_id, signal_id. Use build_receive_row to make one.
    """

    def __init__(
        self, path: str | Path, sampling: GatewayLogSampling
    ) -> None:
        self._path = Path(path)
        self._sampling = sampling
        self.received = 0
        self.written = 0
        self.dedup_hit = 0
        self.invalid = 0

    def record(self, seq: int, payload: Mapping) -> bool:
        """Count one unique record. Write it only when sampled in."""
        self.received += 1
        if not should_write(seq, self._sampling.sample_every):
            return False
        # Parent dir may not exist on first gateway run.
        self._path.parent.mkdir(parents=True, exist_ok=True)
        with self._path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(dict(payload), ensure_ascii=False) + "\n")
        self.written += 1
        return True

    def note_dedup_hit(self) -> None:
        """Count a duplicate that never consumes a seq or a log row."""
        self.received += 1
        self.dedup_hit += 1

    def note_invalid(self) -> None:
        """Count a rejected record that is never logged."""
        self.received += 1
        self.invalid += 1
