"""Receiver record sink: arrivals / counts / events / errors JSONL.

Additive only: sits beside the measurement facade (which it does
not touch) and records what the slimmed forwarder otherwise drops
— sampled per-message arrivals, per-second counters, raw event
bodies (duplicates split out) and DLQ bodies. All writes are
fail-open and go through the existing RecordWriter queue.
"""

from __future__ import annotations

import json
import threading
import time
from typing import Any

from app.services.receiver2.record_writer import RecordWriter


def _utc_now_iso() -> str:
    import datetime

    now = datetime.datetime.now(datetime.timezone.utc)
    return now.strftime("%Y-%m-%dT%H:%M:%S.") + f"{now.microsecond // 1000:03d}Z"


def _body_preview(body: Any, cap: int = 8192) -> Any:
    try:
        text = json.dumps(body, ensure_ascii=False, default=str)
    except Exception:
        text = repr(body)
    if len(text) <= cap:
        return body
    return text[:cap] + "…(truncated)"


class ReceiverLogSink:
    """Writes PC5-style record files for the forwarder plane."""

    def __init__(self, run_dir, service, spool, *,
                 interval_s: float = 1.0) -> None:
        self._writer = RecordWriter(run_dir)
        self._service = service
        self._spool = spool
        self._interval_s = max(float(interval_s or 1.0), 0.05)
        self._stop = threading.Event()
        self._thread: Any = None
        self._prev: dict = {}
        self._prev_lock = threading.Lock()

    # -- record hooks (called by ForwardService) --------------------------
    def on_arrival(self, rec: dict) -> None:
        try:
            self._writer.append("arrivals.jsonl", dict(rec))
        except Exception:
            pass

    def on_event(self, body) -> None:
        try:
            row = dict(body) if isinstance(body, dict) else {"body": body}
            row["ReceivedAt"] = _utc_now_iso()
            self._writer.append("events.jsonl", row)
        except Exception:
            pass

    def on_event_dup(self, body) -> None:
        try:
            row = dict(body) if isinstance(body, dict) else {"body": body}
            row["ReceivedAt"] = _utc_now_iso()
            self._writer.append("events_dup.jsonl", row)
        except Exception:
            pass

    def on_error(self, kind: str, body, reason: str = "unmappable") -> None:
        try:
            self._writer.append("errors.jsonl", {
                "Time": _utc_now_iso(), "Kind": str(kind),
                "Error": str(reason), "Body": _body_preview(body)})
        except Exception:
            pass

    # -- per-second counts --------------------------------------------------
    def _counts_row(self) -> dict:
        snap = self._service.snapshot_counters()
        with self._prev_lock:
            prev = self._prev
            self._prev = dict(snap)
        def delta(key):
            return int(snap.get(key, 0)) - int(prev.get(key, 0))

        proto_cur = snap.get("received_by_protocol") or {}
        proto_prev = prev.get("received_by_protocol") or {}
        received = {
            name: int(proto_cur.get(name, 0)) - int(proto_prev.get(name, 0))
            for name in ("Kafka", "MQTT", "REST")
        }
        spool_counts = {}
        try:
            spool_counts = self._spool.counts()
        except Exception:
            spool_counts = {}
        return {
            "Time": _utc_now_iso(),
            "Received": received,
            "Duplicates": delta("duplicates"),
            "Late": 0,
            "ParseErrors": delta("dlq"),
            "OtherRun": 0,
            "SeqOutOfOrder": delta("seq_ooo"),
            "BundleDuplicates": 0,
            "EventDuplicates": delta("event_duplicates"),
            "QueueLength": int(spool_counts.get("telemetry", 0)),
            "EventsQueue": int(spool_counts.get("event", 0)),
            "SentTelemetry": delta("sent_telemetry"),
            "SentEvents": delta("sent_events"),
            "Retries": delta("retries"),
            "MaxGapMs": self._service.drain_max_gap(),
        }

    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                self._writer.append("counts.jsonl", self._counts_row())
            except Exception:
                pass
            self._stop.wait(self._interval_s)

    # -- lifecycle ------------------------------------------------------------
    def start(self) -> None:
        self._writer.start()
        self._thread = threading.Thread(
            target=self._loop, name="receiver-log-sink", daemon=True)
        self._thread.start()

    def flush(self) -> None:
        try:
            self._writer.flush(timeout=5.0)
        except Exception:
            pass

    def stop(self) -> None:
        self._stop.set()
        try:
            if self._thread is not None:
                self._thread.join(timeout=2.0)
        except Exception:
            pass
        try:
            self._writer.close()
        except Exception:
            pass
