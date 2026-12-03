"""SNTP offset probe (fail-open, disabled unless configured).

Measures the local clock offset against an NTP host once, at startup,
so cross-host legs can carry a real ``clock_uncertainty_ms`` instead of
null. No background threads, no retries: one UDP exchange with a short
timeout. Anything doubtful yields None and the caller keeps None.
"""

from __future__ import annotations

import os
import socket
import struct
import time
from typing import Optional, Tuple

_NTP_EPOCH_OFFSET = 2208988800  # 1900-01-01 -> 1970-01-01 in seconds
_NTP_PORT = 123


def ntp_host_from_env() -> str:
    """Configured NTP host, or "" when unconfigured (default)."""
    try:
        return (os.environ.get("NTP_HOST", "") or "").strip()
    except Exception:
        return ""


def ntp_timeout_from_env(default_s: float = 2.0) -> float:
    try:
        value = float(os.environ.get("NTP_TIMEOUT_S", "") or default_s)
    except (TypeError, ValueError):
        return default_s
    if not 0.1 <= value <= 10.0:
        return default_s
    return value


def _to_unix(ntp_fixed: int) -> float:
    return (ntp_fixed / 2.0 ** 32) - _NTP_EPOCH_OFFSET


def _to_ntp(unix_ts: float) -> int:
    return int((unix_ts + _NTP_EPOCH_OFFSET) * 2.0 ** 32) % 2 ** 64


def measure_offset_ms(host: str, port: int = _NTP_PORT,
                      timeout_s: float = 2.0) -> Optional[Tuple[float, float]]:
    """One SNTP exchange. Returns (offset_ms, rtt_ms) or None.

    offset follows RFC 5905: ((t2 - t1) + (t3 - t4)) / 2 with t1
    originate, t2 receive, t3 transmit, t4 receipt.
    """
    try:
        timeout = max(0.1, min(10.0, float(timeout_s)))
    except (TypeError, ValueError):
        return None
    if not host:
        return None
    request = struct.pack("!B", 0x1B) + b"\x00" * 47
    sock = None
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.settimeout(timeout)
        t1 = time.time()
        sock.sendto(request, (host, int(port)))
        data, _ = sock.recvfrom(48)
        t4 = time.time()
    except (OSError, ValueError, OverflowError):
        return None
    finally:
        try:
            if sock is not None:
                sock.close()
        except Exception:
            pass
    try:
        if len(data) < 48:
            return None
        t2 = _to_unix(struct.unpack("!Q", data[32:40])[0])
        t3 = _to_unix(struct.unpack("!Q", data[40:48])[0])
    except (struct.error, TypeError, ValueError, OverflowError):
        return None
    try:
        offset_s = ((t2 - t1) + (t3 - t4)) / 2.0
        rtt_s = (t4 - t1) - (t3 - t2)
    except (TypeError, ValueError):
        return None
    if rtt_s < 0:
        return None
    return offset_s * 1000.0, rtt_s * 1000.0


def uncertainty_from_probe(host: str | None = None,
                           timeout_s: float | None = None) -> Optional[float]:
    """Uncertainty bound ms (|offset| + rtt/2), or None when unmeasurable."""
    target = host if host else ntp_host_from_env()
    if not target:
        return None
    measured = measure_offset_ms(
        target,
        timeout_s=timeout_s if timeout_s is not None
        else ntp_timeout_from_env())
    if measured is None:
        return None
    offset_ms, rtt_ms = measured
    try:
        bound = abs(float(offset_ms)) + float(rtt_ms) / 2.0
    except (TypeError, ValueError):
        return None
    if bound < 0:
        return None
    return float(bound)
