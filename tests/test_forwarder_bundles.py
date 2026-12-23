"""Bundle recording, OtherRun gating, poison quarantine, offset cursor."""

from __future__ import annotations

import time

from app.services.forwarder.service import ForwardService
from app.services.forwarder.spool import Spool
from app.services.receiver2.broker_lanes import _advance_offset


def _report_body(mid="rep-1", run_id="R2-1"):
    return {
        "RunId": run_id, "MessageId": mid, "EquipmentId": "CMP_001",
        "EquipmentType": "cmp_polisher", "ProcessZone": "CMP",
        "State": "PRODUCTIVE", "Seq": 1, "SampleCount": 2, "LateCount": 1,
        "ClosedBy": "window", "BuiltAt": "2026-12-22T01:00:01.000Z",
        "PeriodStart": "2026-12-22T01:00:00.000Z",
        "PeriodEnd": "2026-12-22T01:00:01.000Z",
        "Signals": [{
            "SignalId": "platen_speed_rpm", "Unit": "rpm",
            "DataType": "float",
            "Last": {"Value": 2.5,
                     "SourceTimestamp": "2026-12-22T01:00:00.500Z"},
            "Samples": [[0, 1.5], [500, 2.5]],
        }],
        "Late": [{
            "SignalId": "platen_speed_rpm", "Value": 1.0,
            "SourceTimestamp": "2026-12-22T00:59:59.900Z",
        }],
    }


class FakePoster:
    def __init__(self, status=200):
        self.calls = []
        self.status = status

    def __call__(self, url, payload, headers):
        self.calls.append(payload)
        return self.status


class FakeSink:
    def __init__(self):
        self.bundles = []
        self.dups = []
        self.errors = []

    def on_bundle(self, body):
        self.bundles.append(body)

    def on_bundle_dup(self, body):
        self.dups.append(body)

    def on_error(self, kind, body, reason="unmappable"):
        self.errors.append((kind, reason))


def _service(tmp_path, poster):
    spool = Spool(str(tmp_path / "spool.db"))
    svc = ForwardService(
        spool, poster,
        ingest_url="http://sim:3000/api/ingest",
        events_url="http://sim:3000/api/events",
        token="tok", interval_s=0.02)
    sink = FakeSink()
    svc.log_sink = sink
    return svc, spool, sink


def _wait(pred, timeout=5.0):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if pred():
            return True
        time.sleep(0.02)
    return False


def test_report_records_bundle_and_counts_late(tmp_path):
    poster = FakePoster()
    svc, spool, sink = _service(tmp_path, poster)
    try:
        svc.start()
        assert svc.submit_report(_report_body(), {}, "Kafka")
        assert _wait(lambda: len(sink.bundles) == 1)
        assert _wait(lambda: svc.sent_telemetry == 3)  # 2 samples + 1 late
        snap = svc.snapshot_counters()
        assert snap["late"] == 1
        assert snap["received_by_protocol"]["Kafka"] == 1
    finally:
        svc.stop()
        spool.close()


def test_duplicate_bundle_recorded_and_not_forwarded(tmp_path):
    poster = FakePoster()
    svc, spool, sink = _service(tmp_path, poster)
    try:
        svc.start()
        assert svc.submit_report(_report_body(), {}, "Kafka")
        assert svc.submit_report(_report_body(), {}, "Kafka")
        assert _wait(lambda: svc.sent_telemetry == 3)
        assert len(sink.bundles) == 1
        assert len(sink.dups) == 1
        assert svc.snapshot_counters()["bundle_duplicates"] == 1
    finally:
        svc.stop()
        spool.close()


def test_other_run_dropped_but_counted(tmp_path):
    poster = FakePoster()
    svc, spool, sink = _service(tmp_path, poster)
    try:
        svc.start()
        svc.current_run_id = "R2-1"
        assert svc.submit_report(_report_body(mid="r2", run_id="R2-OTHER"),
                                 {}, "Kafka")
        snap = svc.snapshot_counters()
        assert snap["other_run"] == 1
        assert snap["received_by_protocol"]["Kafka"] == 1
        assert not sink.bundles
        assert spool.counts()["telemetry"] == 0
    finally:
        svc.stop()
        spool.close()


def test_poison_batch_quarantined_not_wedged(tmp_path):
    poster = FakePoster(status=400)
    svc, spool, sink = _service(tmp_path, poster)
    try:
        svc.start()
        assert svc.submit_report(_report_body(), {}, "Kafka")
        assert _wait(lambda: spool.counts()["telemetry"] == 0, timeout=8.0)
        assert svc.dlq == 3  # 2 samples + 1 late, quarantined after retries
        assert len(sink.errors) == 3
    finally:
        svc.stop()
        spool.close()


def test_offset_cursor_never_jumps_past_failure():
    last_ok: dict = {}
    blocked: set = set()
    _advance_offset(last_ok, blocked, ("t", 0), 10, True)
    _advance_offset(last_ok, blocked, ("t", 0), 11, False)
    _advance_offset(last_ok, blocked, ("t", 0), 12, True)
    assert last_ok[("t", 0)] == 10
