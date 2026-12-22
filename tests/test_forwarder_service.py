"""Forwarder: normalize (no judging), spool, batched lossless send."""

from __future__ import annotations

import time

from app.services.forwarder.service import ForwardService
from app.services.forwarder.spool import Spool


def _signal_body(value=90.0, ts="2026-12-22T01:00:00.100Z", mid="m-1"):
    return {
        "MessageId": mid,
        "EquipmentId": "CMP_001",
        "EquipmentType": "cmp_polisher",
        "ProcessZone": "CMP",
        "Node": {
            "NodeId": "ns=4;s=Tool/cmp_polisher/PlatenSpeedRpm",
            "Value": value,
            "SourceTimestamp": ts,
            "StatusCode": "Good",
            "EngineeringUnits": "rpm",
            "DataType": "float",
            "SignalId": "platen_speed_rpm",
        },
    }


def _report_body():
    return {
        "RunId": "R2-1", "MessageId": "rep-1", "EquipmentId": "CMP_001",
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


def _judge_event():
    return {
        "Type": "judge_event", "SchemaDialect": "fab_judge_event_v1",
        "EventId": "R2-1/R-X1/FACILITY_001/RAISED/1000", "RunId": "R2-1",
        "RuleId": "R-X1", "State": "RAISED", "Severity": "CRITICAL",
        "CauseEquipmentId": "FACILITY_001",
        "CauseEquipmentType": "utility_chiller",
        "AffectedEquipmentIds": ["ETCH_1_010"],
        "DecidingTime": "2026-12-22T01:00:00.000Z",
        "DetectedAt": "2026-12-22T01:00:00.050Z",
        "Action": [{"Code": "HIGHLIGHT_CAUSE", "Text": "이상"}],
    }


class FakePoster:
    def __init__(self, statuses=()):
        self.calls = []
        self._statuses = list(statuses)

    def __call__(self, url, payload, headers):
        self.calls.append((url, payload))
        if self._statuses:
            return self._statuses.pop(0)
        return 200


def _service(tmp_path, poster, **kw):
    spool = Spool(str(tmp_path / "spool.db"))
    return ForwardService(
        spool, poster,
        ingest_url="http://sim:3000/api/ingest",
        events_url="http://sim:3000/api/events",
        token="tok", interval_s=0.02, **kw), spool


def _wait_for(pred, timeout=3.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if pred():
            return True
        time.sleep(0.01)
    return False


# -- normalize --------------------------------------------------------

def test_signal_becomes_ingest_message(tmp_path):
    poster = FakePoster()
    svc, spool = _service(tmp_path, poster)
    try:
        assert svc.submit_signal(_signal_body(), {}, "Kafka")
        rows = spool.take("telemetry", 10)
        assert len(rows) == 1
        msg = rows[0][1]
        assert msg["message_id"] == "m-1"  # sender id preserved (sim dedup)
        assert msg["equipment_id"] == "CMP_001"
        assert msg["equipment_type"] == "cmp_polisher"
        assert msg["signal_id"] == "platen_speed_rpm"
        assert msg["value"] == 90.0
        assert msg["unit"] == "rpm"
        assert msg["quality"] == "GOOD"
        assert msg["event_time"] == "2026-12-22T01:00:00.100Z"
        assert msg["sequence"] >= 0
        assert svc.submit_signal(_signal_body(mid="m-2"), {}, "Kafka")
        rows2 = spool.take("telemetry", 10)
        seqs = [r[1]["sequence"] for r in rows2]
        assert seqs[1] > seqs[0]  # per-stream monotonic
    finally:
        spool.close()


def test_report_expands_every_sample(tmp_path):
    poster = FakePoster()
    svc, spool = _service(tmp_path, poster)
    try:
        assert svc.submit_report(_report_body(), {}, "Kafka")
        rows = spool.take("telemetry", 10)
        assert len(rows) == 3  # 2 samples + 1 late, nothing collapsed
        times = [r[1]["event_time"] for r in rows]
        assert times[0] == "2026-12-22T01:00:00.000Z"
        assert times[1] == "2026-12-22T01:00:00.500Z"
        ids = [r[1]["message_id"] for r in rows]
        assert len(set(ids)) == 3
    finally:
        spool.close()


def test_judge_event_projects_to_sim_envelope(tmp_path):
    poster = FakePoster()
    svc, spool = _service(tmp_path, poster)
    try:
        assert svc.submit_event(_judge_event())
        rows = spool.take("event", 10)
        assert len(rows) == 1
        env = rows[0][1]
        for key in ("event_id", "event_type", "event_status",
                    "equipment_id", "equipment_type", "policy_id",
                    "rule_id", "severity", "source_timestamp_utc",
                    "detected_at_utc"):
            assert env.get(key), key
        assert env["event_status"] == "ACTIVE"
        assert env["severity"] == "FAULT"
    finally:
        spool.close()


def test_invalid_signal_goes_to_dlq_not_spool(tmp_path):
    poster = FakePoster()
    svc, spool = _service(tmp_path, poster)
    try:
        assert svc.submit_signal({"nope": 1}, {}, "REST")  # consumed
        assert spool.take("telemetry", 10) == []
        assert svc.stats()["dlq"] == 1
    finally:
        spool.close()


# -- sender -----------------------------------------------------------

def test_sender_batches_and_acks(tmp_path):
    poster = FakePoster()
    svc, spool = _service(tmp_path, poster, batch=2)
    try:
        for i in range(3):
            assert svc.submit_signal(
                _signal_body(mid=f"m{i}"), {}, "Kafka")
        svc.start()
        assert _wait_for(lambda: spool.counts()["telemetry"] == 0)
        sizes = [len(p["messages"]) for _u, p in poster.calls]
        assert sizes == [2, 1]
        assert svc.stats()["sent_telemetry"] == 3
    finally:
        svc.stop()
        spool.close()


def test_sender_retries_then_delivers_exactly_once_acked(tmp_path):
    poster = FakePoster(statuses=[500, 500])
    svc, spool = _service(tmp_path, poster)
    try:
        assert svc.submit_signal(_signal_body(mid="m1"), {}, "Kafka")
        svc.start()
        assert _wait_for(lambda: spool.counts()["telemetry"] == 0)
        assert svc.stats()["retries"] >= 2
        assert svc.stats()["sent_telemetry"] == 1
    finally:
        svc.stop()
        spool.close()
