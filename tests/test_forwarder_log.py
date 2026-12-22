"""Missing-record backfill: arrivals ledger, per-second counts,
events/duplicates ledger, DLQ error bodies. Measurement untouched.
"""

from __future__ import annotations

import json
import time
from pathlib import Path

from app.services.forwarder.log_sink import ReceiverLogSink
from app.services.forwarder.service import ForwardService
from app.services.forwarder.spool import Spool


def _signal(mid="m1", ts="2026-12-22T01:00:00.100Z", value=90.0):
    return {
        "MessageId": mid, "EquipmentId": "CMP_001",
        "EquipmentType": "cmp_polisher", "ProcessZone": "CMP",
        "Node": {"NodeId": "ns=4;s=Tool/cmp_polisher/PlatenSpeedRpm",
                 "Value": value, "SourceTimestamp": ts,
                 "StatusCode": "Good", "EngineeringUnits": "rpm",
                 "DataType": "float", "SignalId": "platen_speed_rpm"},
    }


def _event(eid="E1", state="RAISED"):
    return {
        "Type": "judge_event", "SchemaDialect": "fab_judge_event_v1",
        "EventId": eid, "RunId": "R2-1", "RuleId": "R-X1",
        "State": state, "Severity": "CRITICAL",
        "CauseEquipmentId": "FACILITY_001",
        "CauseEquipmentType": "utility_chiller",
        "AffectedEquipmentIds": [],
        "DecidingTime": "2026-12-22T01:00:00.000Z",
        "DetectedAt": "2026-12-22T01:00:00.050Z",
        "Action": [{"Code": "NOTIFY", "Text": "x"}],
    }


class FakeSink:
    def __init__(self):
        self.arrivals = []
        self.events = []
        self.dups = []
        self.errors = []

    def on_arrival(self, rec):
        self.arrivals.append(rec)

    def on_event(self, body):
        self.events.append(body)

    def on_event_dup(self, body):
        self.dups.append(body)

    def on_error(self, kind, body, reason):
        self.errors.append((kind, body, reason))


def _service(tmp_path, sink=None, **kw):
    spool = Spool(str(tmp_path / "spool.db"))
    return ForwardService(
        spool, lambda u, p, h: 200,
        ingest_url="http://sim/ingest", events_url="http://sim/events",
        log_sink=sink, **kw), spool


def test_arrivals_sampled_with_sent_at(tmp_path):
    sink = FakeSink()
    svc, spool = _service(tmp_path, sink, arrivals_every=2)
    try:
        for i in range(4):
            assert svc.submit_signal(
                _signal(mid=f"m{i}"), {}, "Kafka",
                sent_at_ms=1700000000000 + i * 100)
        assert len(sink.arrivals) == 2  # every=2 sampling
        rec = sink.arrivals[0]
        assert rec["EquipmentId"] == "CMP_001"
        assert rec["SignalId"] == "platen_speed_rpm"
        assert rec["Protocol"] == "Kafka"
        assert rec["SentAt"] is not None and rec["SourceTimestamp"]
    finally:
        spool.close()


def test_counters_protocol_dup_and_ooo(tmp_path):
    sink = FakeSink()
    svc, spool = _service(tmp_path, sink)
    try:
        svc.submit_signal(_signal(mid="dup"), {}, "Kafka")
        svc.submit_signal(_signal(mid="dup"), {}, "MQTT")  # same sender id
        svc.submit_signal(
            _signal(mid="old", ts="2026-12-22T00:59:59.000Z"), {}, "REST")
        snap = svc.snapshot_counters()
        assert snap["received_by_protocol"] == {
            "Kafka": 1, "MQTT": 1, "REST": 1}
        assert snap["duplicates"] == 1
        assert snap["seq_ooo"] == 1  # older source ts on same stream
    finally:
        spool.close()


def test_event_duplicate_split(tmp_path):
    sink = FakeSink()
    svc, spool = _service(tmp_path, sink)
    try:
        assert svc.submit_event(_event())
        assert svc.submit_event(_event())  # same EventId
        assert len(sink.events) == 1
        assert len(sink.dups) == 1
        assert svc.snapshot_counters()["event_duplicates"] == 1
        # duplicate is not re-spooled (sim would dedup anyway)
        assert spool.counts()["event"] == 1
    finally:
        spool.close()


def test_dlq_body_recorded(tmp_path):
    sink = FakeSink()
    svc, spool = _service(tmp_path, sink)
    try:
        assert svc.submit_signal({"nope": 1}, {}, "REST")
        assert len(sink.errors) == 1
        kind, body, _reason = sink.errors[0]
        assert kind == "signal" and body == {"nope": 1}
        assert svc.snapshot_counters()["dlq"] == 1
    finally:
        spool.close()


def test_log_sink_writes_files(tmp_path):
    spool = Spool(str(tmp_path / "spool.db"))
    svc = ForwardService(
        spool, lambda u, p, h: 200,
        ingest_url="http://sim/ingest", events_url="http://sim/events",
        arrivals_every=1)
    sink = ReceiverLogSink(tmp_path / "run1", svc, spool, interval_s=0.15)
    svc.log_sink = sink
    sink.start()
    try:
        assert svc.submit_signal(_signal(mid="f1"), {}, "Kafka")
        assert svc.submit_event(_event())
        assert svc.submit_event(_event())  # dup path
        assert svc.submit_signal({"bad": True}, {}, "REST")  # dlq path
        deadline = time.monotonic() + 4.0
        counts_file = tmp_path / "run1" / "counts.jsonl"
        while time.monotonic() < deadline:
            if counts_file.is_file() and counts_file.read_text().strip():
                break
            time.sleep(0.05)
        sink.flush()
        run_dir = tmp_path / "run1"
        arrivals = [json.loads(x) for x in
                    (run_dir / "arrivals.jsonl").read_text().splitlines()
                    if x.strip()]
        events = [json.loads(x) for x in
                  (run_dir / "events.jsonl").read_text().splitlines()
                  if x.strip()]
        dups = [json.loads(x) for x in
                (run_dir / "events_dup.jsonl").read_text().splitlines()
                if x.strip()]
        errors = [json.loads(x) for x in
                  (run_dir / "errors.jsonl").read_text().splitlines()
                  if x.strip()]
        counts = [json.loads(x) for x in
                  counts_file.read_text().splitlines() if x.strip()]
        assert len(arrivals) == 1
        assert len(events) == 1 and len(dups) == 1 and len(errors) == 1
        # counts rows are per-second deltas: assert over the series.
        assert sum(r["Received"]["Kafka"] for r in counts) >= 1
        assert sum(r["EventDuplicates"] for r in counts) >= 1
        assert sum(r["ParseErrors"] for r in counts) >= 1
        assert "MaxGapMs" in counts[-1] and "QueueLength" in counts[-1]
    finally:
        sink.stop()
        spool.close()
