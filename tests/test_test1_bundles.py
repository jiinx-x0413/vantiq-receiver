"""시험1 묶음·기록: 표본 → bundles.jsonl (채점 재료), events.jsonl 상시 존재."""

from __future__ import annotations

import json

from app.services.forwarder.log_sink import ReceiverLogSink
from app.services.forwarder.service import ForwardService
from app.services.forwarder.spool import Spool
from app.services.receiver2.engine import Test1Engine as Engine

T0 = "2026-12-22T01:00:00.000Z"
TEND = "2026-12-22T01:00:00.950Z"


def _body(mid, sid, value, ts, unit="enum", dtype="string"):
    return {
        "MessageId": mid, "EquipmentId": "CMP_001",
        "EquipmentType": "cmp_polisher", "ProcessZone": "CMP",
        "RunId": "R2-TEST",
        "Node": {"NodeId": f"ns=4;s=Tool/x/{sid}",
                 "Value": value, "SourceTimestamp": ts,
                 "StatusCode": "Good", "EngineeringUnits": unit,
                 "DataType": dtype, "SignalId": sid},
    }


def test_test1_bundles_written(tmp_path):
    spool = Spool(str(tmp_path / "spool.db"))
    svc = ForwardService(
        spool, lambda u, p, h: 200,
        ingest_url="http://sim/ingest", events_url="http://sim/events",
        arrivals_every=1)
    run_dir = tmp_path / "R2-TEST"
    sink = ReceiverLogSink(run_dir, svc, spool, interval_s=0.15)
    svc.log_sink = sink
    svc.current_run_id = "R2-TEST"
    eng = Engine("R2-TEST", T0, TEND,
                      on_bundle=sink.on_bundle, on_event=sink.on_event)
    svc.test1_engine = eng
    sink.start()
    try:
        headers = {"run-id": "R2-TEST"}
        assert svc.submit_signal(
            _body("s0", "equipment_state", "PRODUCTIVE",
                  "2026-12-22T01:00:00.000Z"), headers, "Kafka")
        assert svc.submit_signal(
            _body("s1", "platen_speed_rpm", 90.0,
                  "2026-12-22T01:00:00.100Z", "rpm", "float"),
            headers, "Kafka")
        assert svc.submit_signal(
            _body("s2", "platen_speed_rpm", 91.5,
                  "2026-12-22T01:00:00.500Z", "rpm", "float"),
            headers, "Kafka")
        eng.finish(1700000001000)
        sink.flush()
    finally:
        sink.stop()
        spool.close()

    bundles = [json.loads(x) for x in
               (run_dir / "bundles.jsonl").read_text().splitlines() if x.strip()]
    assert len(bundles) == 1
    row = bundles[0]
    assert row["RunId"] == "R2-TEST"
    assert row["EquipmentId"] == "CMP_001"
    assert row["Seq"] == 1
    assert row["PeriodStart"] == "2026-12-22T01:00:00.000Z"
    assert row["PeriodEnd"] == "2026-12-22T01:00:01.000Z"
    assert row["State"] == "PRODUCTIVE"
    assert row["SampleCount"] == 2  # equipment_state is not a sample
    assert row["LateCount"] == 0
    assert row["LastValues"] == {
        "platen_speed_rpm": [91.5, "2026-12-22T01:00:00.500Z"]}
    # No judged events in this scenario, but the file must exist for the scorer.
    assert (run_dir / "events.jsonl").is_file()
    assert (run_dir / "events.jsonl").read_text().strip() == ""
