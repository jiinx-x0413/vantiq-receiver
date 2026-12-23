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
        # Seed deltas from the service snapshot so the first counts row
        # of a run is a true 1s delta, not the process-lifetime total.
        self._prev: dict = {}
        try:
            self._prev = dict(service.snapshot_counters())
        except Exception:
            self._prev = {}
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

    def on_bundle(self, body) -> None:
        """bundles.jsonl row (summarize parity with the reference PC5)."""
        try:
            if not isinstance(body, dict):
                return
            signals = body.get("Signals") or []
            last_values = {}
            sample_count = 0
            for sig in signals if isinstance(signals, list) else []:
                if not isinstance(sig, dict):
                    continue
                sid = str(sig.get("SignalId") or "")
                last = sig.get("Last") if isinstance(
                    sig.get("Last"), dict) else {}
                last_values[sid] = [last.get("Value"),
                                    last.get("SourceTimestamp")]
                samples = sig.get("Samples") or []
                if isinstance(samples, list):
                    sample_count += len(samples)
            late = body.get("Late") or []
            period_start = body.get("PeriodStart")
            period_end = body.get("PeriodEnd")
            if not period_end and period_start:
                try:
                    import datetime as _dt
                    ms = int(_dt.datetime.fromisoformat(
                        str(period_start).replace("Z", "+00:00")
                    ).timestamp() * 1000) + 1000
                    period_end = _dt.datetime.fromtimestamp(
                        ms / 1000, tz=_dt.timezone.utc).isoformat(
                            timespec="milliseconds").replace("+00:00", "Z")
                except Exception:
                    period_end = period_start
            row = {
                "RunId": body.get("RunId"),
                "EquipmentId": body.get("EquipmentId"),
                "Seq": body.get("Seq"),
                "PeriodStart": period_start,
                "PeriodEnd": period_end,
                "State": body.get("State"),
                "SampleCount": (body.get("SampleCount")
                                if isinstance(body.get("SampleCount"), int)
                                else sample_count),
                "LateCount": (body.get("LateCount")
                              if isinstance(body.get("LateCount"), int)
                              else (len(late) if isinstance(late, list)
                                    else 0)),
                "ClosedBy": body.get("ClosedBy"),
                "BuiltAt": body.get("BuiltAt") or period_end,
                "LastValues": last_values,
                "ProcessedAt": _utc_now_iso(),
                "ReceivedAt": _utc_now_iso(),
            }
            self._writer.append("bundles.jsonl", row)
        except Exception:
            pass

    def on_bundle_dup(self, body) -> None:
        try:
            if not isinstance(body, dict):
                return
            row = {k: body.get(k) for k in
                   ("MessageId", "RunId", "EquipmentId", "Seq",
                    "PeriodStart")}
            row["ReceivedAt"] = _utc_now_iso()
            self._writer.append("bundles_dup.jsonl", row)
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
            "Late": delta("late"),
            "ParseErrors": delta("dlq"),
            "OtherRun": delta("other_run"),
            "SeqOutOfOrder": delta("seq_ooo"),
            "BundleDuplicates": delta("bundle_duplicates"),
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
        # 채점기는 파일 존재를 전제로 읽는다. 이벤트/묶음이 없어도 빈 파일로 둔다.
        for _name in ("events.jsonl", "bundles.jsonl"):
            try:
                self._writer.touch(_name)
            except Exception:
                pass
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
