"""DB sink hooks: gated by DATABASE_ENABLED, fail-open, spool-first."""

from __future__ import annotations

import os

from app.services.forwarder.service import ForwardService
from app.services.forwarder.spool import Spool


def _signal(mid="m1"):
    return {
        "MessageId": mid, "EquipmentId": "CMP_001",
        "EquipmentType": "cmp_polisher", "ProcessZone": "CMP",
        "Node": {"NodeId": "ns=4;s=Tool/cmp_polisher/PlatenSpeedRpm",
                 "Value": 90.0,
                 "SourceTimestamp": "2026-12-22T01:00:00.100Z",
                 "StatusCode": "Good", "EngineeringUnits": "rpm",
                 "DataType": "float", "SignalId": "platen_speed_rpm"},
    }


def _report():
    return {
        "RunId": "R2-1", "MessageId": "rep-1", "EquipmentId": "CMP_001",
        "EquipmentType": "cmp_polisher", "ProcessZone": "CMP",
        "State": "PRODUCTIVE", "Seq": 1, "SampleCount": 1, "LateCount": 0,
        "ClosedBy": "window", "BuiltAt": "2026-12-22T01:00:01.000Z",
        "PeriodStart": "2026-12-22T01:00:00.000Z",
        "PeriodEnd": "2026-12-22T01:00:01.000Z",
        "Signals": [{"SignalId": "platen_speed_rpm", "Unit": "rpm",
                     "DataType": "float",
                     "Last": {"Value": 1.5,
                              "SourceTimestamp": "2026-12-22T01:00:00.000Z"},
                     "Samples": [[0, 1.5]]}],
        "Late": [],
    }


class FakeSink:
    def __init__(self):
        self.signals = []
        self.reports = []
        self.events = []

    def on_signal(self, msg, body=None):
        self.signals.append((msg, body))

    def on_report(self, body):
        self.reports.append(body)

    def on_event(self, body):
        self.events.append(body)


def _event():
    return {
        "Type": "judge_event", "SchemaDialect": "fab_judge_event_v1",
        "EventId": "R2-1/R-X1/FACILITY_001/RAISED/1000", "RunId": "R2-1",
        "RuleId": "R-X1", "State": "RAISED", "Severity": "CRITICAL",
        "CauseEquipmentId": "FACILITY_001",
        "CauseEquipmentType": "utility_chiller",
        "AffectedEquipmentIds": [],
        "DecidingTime": "2026-12-22T01:00:00.000Z",
        "DetectedAt": "2026-12-22T01:00:00.050Z",
        "Action": [{"Code": "NOTIFY", "Text": "x"}],
    }


def test_sink_hooks_fire_after_spool(tmp_path):
    spool = Spool(str(tmp_path / "spool.db"))
    sink = FakeSink()
    svc = ForwardService(spool, lambda u, p, h: 200,
                         ingest_url="http://sim/ingest",
                         events_url="http://sim/events", db_sink=sink)
    try:
        assert svc.submit_signal(_signal(), {}, "Kafka")
        assert svc.submit_report(_report(), {}, "Kafka")
        assert svc.submit_event(_event())
        assert len(sink.signals) == 1
        assert sink.signals[0][0]["message_id"] == "m1"
        assert len(sink.reports) == 1
        assert len(sink.events) == 1
        # spool remains the source of truth regardless of sink
        assert spool.counts()["telemetry"] == 2
        assert spool.counts()["event"] == 1
    finally:
        spool.close()


def test_sink_failure_never_blocks_forwarding(tmp_path):
    class BoomSink:
        def on_signal(self, msg, body=None):
            raise RuntimeError("db exploded")

        def on_report(self, body):
            raise RuntimeError("db exploded")

        def on_event(self, body):
            raise RuntimeError("db exploded")

    spool = Spool(str(tmp_path / "spool.db"))
    svc = ForwardService(spool, lambda u, p, h: 200,
                         ingest_url="http://sim/ingest",
                         events_url="http://sim/events", db_sink=BoomSink())
    try:
        assert svc.submit_signal(_signal(), {}, "Kafka")
        assert spool.counts()["telemetry"] == 1
    finally:
        spool.close()


def test_db_enabled_gate_parsing(monkeypatch):
    from app import composition

    monkeypatch.setenv("DATABASE_ENABLED", "0")
    assert composition.db_enabled() is False
    monkeypatch.setenv("DATABASE_ENABLED", "1")
    assert composition.db_enabled() is True
    monkeypatch.setenv("DATABASE_ENABLED", "true")
    assert composition.db_enabled() is True
    monkeypatch.delenv("DATABASE_ENABLED", raising=False)
    assert composition.db_enabled() is False
    monkeypatch.setenv("DATABASE_ENABLED", "off")
    assert composition.db_enabled() is False
