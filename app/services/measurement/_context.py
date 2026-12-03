"""Correlation context: local IDs, shared experiment join, peer cache."""

from __future__ import annotations

import os
import time
import uuid
from typing import Any


def _env_uncertainty_ms() -> float | None:
    """Configured clock uncertainty (NTP-measured, operator-supplied).

    Reads ``MEASUREMENT_CLOCK_UNCERTAINTY_MS`` (fallback
    ``CLOCK_UNCERTAINTY_MS``). Returns None when unset/unparseable so
    cross-host legs stay N/A instead of 0-filled.
    """
    for key in ("MEASUREMENT_CLOCK_UNCERTAINTY_MS", "CLOCK_UNCERTAINTY_MS"):
        raw = os.environ.get(key)
        if raw is None or str(raw).strip() == "":
            continue
        try:
            val = float(str(raw).strip())
        except (TypeError, ValueError):
            continue
        if val >= 0:
            return val
    return None


class CorrelationContext:
    """Owns identity only. No I/O, no clocks for math, no comparisons."""

    def __init__(self) -> None:
        self.process_session_id = uuid.uuid4().hex
        self.local_experiment_id = f"local-{uuid.uuid4().hex[:12]}"
        self.experiment_id = self.local_experiment_id
        self.campaign_id: str | None = None
        self.case_id: str | None = None
        self.trial_id: str | None = None
        self.peer_session_id: str | None = None
        self.sync_state = "pending"
        self.clock_uncertainty_ms: float | None = _env_uncertainty_ms()
        self.process_started_at_utc: str = self.utc_now()
        # True when the two start stamps differ by less than the known
        # clock uncertainty (order between the hosts cannot be trusted);
        # False when the order is certain; None when undeterminable.
        self.clock_order_uncertain: bool | None = None

    def start_experiment(
        self,
        campaign: str | None = None,
        case: str | None = None,
        trial: str | None = None,
        local_exp: str | None = None,
    ) -> str:
        if local_exp:
            self.local_experiment_id = str(local_exp)
        self.campaign_id = campaign
        self.case_id = case
        self.trial_id = trial
        self.experiment_id = self.local_experiment_id
        self.sync_state = "pending"
        return self.experiment_id

    @staticmethod
    def _started_at_seconds(value: Any) -> float | None:
        """Parse a handshake start stamp to epoch seconds (None if absent)."""
        import datetime

        if value is None or isinstance(value, bool):
            return None
        if isinstance(value, (int, float)):
            try:
                stamp = float(value)
            except (TypeError, ValueError):
                return None
            return stamp if stamp > 0 else None
        if not isinstance(value, str) or not value.strip():
            return None
        try:
            moment = datetime.datetime.fromisoformat(
                value.strip().replace("Z", "+00:00"))
        except ValueError:
            return None
        if moment.tzinfo is None:
            moment = moment.replace(tzinfo=datetime.timezone.utc)
        try:
            stamp = moment.timestamp()
        except (OverflowError, OSError, ValueError):
            return None
        return stamp if stamp > 0 else None

    def handshake(self) -> dict:
        """Outbound handshake payload (protocol 1.0 + start stamp)."""
        try:
            return {
                "protocol_version": "1.0",
                "local_experiment_id": self.local_experiment_id,
                "process_session_id": self.process_session_id,
                "process_started_at_utc": self.process_started_at_utc,
                "clock_uncertainty_ms": self.clock_uncertainty_ms,
            }
        except Exception:
            return {"protocol_version": "1.0"}

    def _assess_clock_order(self, remote_started_s: float | None) -> None:
        """Set clock_order_uncertain from the two start stamps.

        ver.3 4-4: when the start-time difference is smaller than the
        known uncertainty bound, host order cannot be trusted. None
        when either side is missing (never False by default).
        """
        try:
            local_started = self._started_at_seconds(
                getattr(self, "process_started_at_utc", None))
        except Exception:
            local_started = None
        try:
            unc = self.clock_uncertainty_ms
            if not isinstance(unc, (int, float)) or isinstance(unc, bool):
                unc = None
        except Exception:
            unc = None
        try:
            if (local_started is None or remote_started_s is None
                    or unc is None or not (unc >= 0)):
                self.clock_order_uncertain = None
                return
            self.clock_order_uncertain = bool(
                abs(remote_started_s - local_started) * 1000.0
                < float(unc))
        except Exception:
            self.clock_order_uncertain = None

    def synchronize(self, handshake: dict) -> str:
        """Idempotent join. Bad input keeps local and records pending/error.

        Newest starter wins: the remote experiment is adopted only when
        its ``process_started_at_utc`` is strictly newer than ours; ties
        keep local. Peers without a start stamp use the legacy adopt
        path so older senders still join.
        """
        try:
            data = dict(handshake or {})
        except (TypeError, ValueError):
            self.sync_state = "error"
            return self.experiment_id
        if data.get("protocol_version") != "1.0":
            self.sync_state = "error"
            return self.experiment_id
        remote_exp = data.get("local_experiment_id")
        remote_session = data.get("process_session_id")
        if not remote_exp:
            self.sync_state = "error"
            return self.experiment_id
        if (
            remote_session is not None
            and remote_session == self.peer_session_id
            and self.experiment_id == str(remote_exp)
        ):
            self.sync_state = "synced"
            return self.experiment_id
        remote_started = self._started_at_seconds(
            data.get("process_started_at_utc"))
        self._assess_clock_order(remote_started)
        if remote_started is not None:
            local_started = self._started_at_seconds(
                getattr(self, "process_started_at_utc", None))
            if local_started is not None and remote_started <= local_started:
                if remote_session is not None:
                    self.peer_session_id = str(remote_session)
                self.sync_state = "synced"
                return self.experiment_id
        self.experiment_id = str(remote_exp)
        if remote_session is not None:
            self.peer_session_id = str(remote_session)
        uncertainty = data.get("clock_uncertainty_ms")
        try:
            remote_unc = float(uncertainty) if uncertainty is not None else None
            if remote_unc is not None and not (remote_unc >= 0):
                remote_unc = None
        except (TypeError, ValueError):
            remote_unc = None
        candidates = [u for u in (self.clock_uncertainty_ms, remote_unc)
                      if isinstance(u, (int, float)) and not isinstance(u, bool) and u >= 0]
        self.clock_uncertainty_ms = float(max(candidates)) if candidates else None
        self.sync_state = "synced"
        return self.experiment_id

    @staticmethod
    def normalize_message_id(raw) -> str:
        if raw is None or raw == "":
            return f"unknown:{uuid.uuid4().hex[:12]}"
        text = str(raw)
        if "|" in text or ":" in text:
            return text
        return text

    def snapshot_ids(self) -> dict:
        return {
            "experiment_id": self.experiment_id,
            "local_experiment_id": self.local_experiment_id,
            "process_session_id": self.process_session_id,
            "campaign_id": self.campaign_id,
            "case_id": self.case_id,
            "trial_id": self.trial_id,
            "peer_session_id": self.peer_session_id,
            "sync_state": self.sync_state,
            # Clock metadata for cross-system joins. None until a
            # handshake supplies it; never 0 (unmeasured, not zero).
            "clock_uncertainty_ms": self.clock_uncertainty_ms,
            # ver.3 4-4: True when host start order is within the
            # uncertainty bound (order untrustworthy), else False/None.
            "clock_order_uncertain": self.clock_order_uncertain,
        }

    @staticmethod
    def utc_now() -> str:
        """Current UTC with millisecond precision (relay<->sim join key).

        Second-quantized stamps collapse every sub-second transit pair
        to a 0ms delta; readers accept both ``...SSZ`` and ``...SS.sssZ``.
        """
        import datetime

        try:
            return (
                datetime.datetime.now(tz=datetime.timezone.utc)
                .isoformat(timespec="milliseconds")
                .replace("+00:00", "Z")
            )
        except Exception:
            return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
