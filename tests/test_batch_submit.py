"""Batch signal submit: one spool commit per batch, per-item ok flags."""

from __future__ import annotations

from app.services.forwarder.service import ForwardService
from app.services.forwarder.spool import Spool


def _signal(mid, ts="2026-12-22T01:00:00.100Z", value=90.0, run_id=None):
    body = {
        "MessageId": mid, "EquipmentId": "CMP_001",
        "EquipmentType": "cmp_polisher", "ProcessZone": "CMP",
        "Node": {"NodeId": "ns=4;s=Tool/x", "Value": value,
                 "SourceTimestamp": ts, "StatusCode": "Good",
                 "EngineeringUnits": "rpm", "DataType": "float",
                 "SignalId": "platen_speed_rpm"},
    }
    if run_id is not None:
        body["RunId"] = run_id
    return body


def test_batch_submit_counts_and_spool(tmp_path):
    spool = Spool(str(tmp_path / "spool.db"))
    svc = ForwardService(
        spool, lambda u, p, h: 200,
        ingest_url="http://sim/ingest", events_url="http://sim/events")
    svc.current_run_id = "R2-BATCH"
    try:
        items = [
            (_signal("b1", run_id="R2-BATCH"), {"run-id": "R2-BATCH"}, "Kafka", None),
            (_signal("b2", run_id="R2-BATCH"), {"run-id": "R2-BATCH"}, "MQTT", None),
            ({"nope": 1}, {}, "Kafka", None),  # DLQ: consumed
            (_signal("b3", run_id="R2-OTHER"), {"run-id": "R2-OTHER"}, "Kafka", None),
        ]
        oks = svc.submit_signals_batch(items)
        assert oks == [True, True, True, True]
        snap = svc.snapshot_counters()
        assert snap["received_by_protocol"] == {
            "Kafka": 2, "MQTT": 1, "REST": 0}  # DLQ item not counted as received
        assert snap["dlq"] == 1
        assert snap["other_run"] == 1
        assert spool.counts()["telemetry"] == 2
    finally:
        spool.close()
