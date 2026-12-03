"""Shared measurement contract: schema version, IDs, sampling rule."""

from __future__ import annotations

import hashlib

SCHEMA_VERSION = "1.0"

REQUIRED_IDS = (
    "experiment_id",
    "local_experiment_id",
    "process_session_id",
    "campaign_id",
    "case_id",
    "trial_id",
    "result_id",
    "message_id",
    "trace_id",
    "event_id",
)

BUCKET_EDGES_MS = (1, 5, 10, 25, 50, 100, 250, 500, 1000, 2000, 5000)


def should_sample(result_id: str, ratio: int = 1) -> bool:
    """Deterministic trace sampling: sha256(result_id) mod ratio == 0.

    The digest is taken as a whole (full 32-byte big-endian integer),
    matching the measurement contract, so join readers using the
    documented rule select exactly the recorded rows. The default
    ratio 1 keeps every record so both projects can join every
    message. Pass a larger ratio to downsample.
    """
    ratio = max(1, int(ratio or 1))
    if ratio == 1:
        return True
    digest = hashlib.sha256(str(result_id).encode("utf-8")).digest()
    return int.from_bytes(digest, "big") % ratio == 0


def to_utc_str(value):
    """Normalize an event time to RFC3339 UTC or None.

    Strings pass through; int/float epoch values convert (milliseconds
    when large, seconds otherwise). Anything else yields None so a
    missing value is never stored as 0.

    Millisecond precision: sub-second transit legs (relay->sim) join on
    these stamps, and second-quantized UTC collapses every pair to a
    0ms delta. Readers must accept both ``...SSZ`` and ``...SS.sssZ``.
    """
    import datetime

    if isinstance(value, str):
        text = value.strip()
        return text if text else None
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        try:
            stamp = float(value)
        except (TypeError, ValueError):
            return None
        if stamp > 1e11:
            stamp = stamp / 1000.0
        try:
            return (
                datetime.datetime.fromtimestamp(
                    stamp, tz=datetime.timezone.utc
                ).isoformat(timespec="milliseconds").replace("+00:00", "Z")
            )
        except (OverflowError, OSError, ValueError):
            return None
    return None
