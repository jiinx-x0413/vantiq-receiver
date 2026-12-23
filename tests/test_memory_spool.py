"""MemorySpool roundtrip + async engine worker drain."""

from __future__ import annotations

import json
import time

from app.services.forwarder.service import ForwardService
from app.services.forwarder.spool import MemorySpool
from app.services.receiver2.engine import Test1Engine


def test_memory_spool_ttl_expires(tmp_path, monkeypatch):
    import time as _time

    monkeypatch.setenv("AUTO_MEMORY_CLEAR", "1")
    monkeypatch.setenv("RECEIVER_SPOOL_MEMORY_TTL_S", "0.2")
    spool = MemorySpool(max_rows=100, path=str(tmp_path / "spool.db"))
    try:
        assert spool.enqueue_and_wait("telemetry", [{"a": 1}, {"a": 2}])
        assert spool.counts()["telemetry"] == 2
        _time.sleep(0.35)
        assert spool.counts()["telemetry"] == 0  # expired after TTL
    finally:
        spool.close()


def test_memory_spool_no_ttl_by_default(tmp_path, monkeypatch):
    import time as _time

    monkeypatch.delenv("AUTO_MEMORY_CLEAR", raising=False)
    spool = MemorySpool(max_rows=100, path=str(tmp_path / "spool.db"))
    try:
        assert spool.enqueue_and_wait("telemetry", [{"a": 1}])
        _time.sleep(0.25)
        assert spool.counts()["telemetry"] == 1  # kept without the toggle
    finally:
        spool.close()


def test_memory_spool_roundtrip(tmp_path):
    spool = MemorySpool(max_rows=100, path=str(tmp_path / "spool.db"))
    try:
        assert spool.enqueue_and_wait(
            "telemetry", [{"a": 1}, {"a": 2}, {"a": 3}])
        rows = spool.take("telemetry", 2)
        assert [r[1]["a"] for r in rows] == [1, 2]
        spool.ack("telemetry", [rows[0][0]])
        assert spool.counts() == {"telemetry": 2, "event": 0}
        backup = tmp_path / "backup.jsonl"
        spool.backup_to(backup)
        assert spool.clear_all() == 2
        assert spool.counts() == {"telemetry": 0, "event": 0}
        assert spool.enqueue_and_wait("telemetry", [{"a": 4}])
        assert spool.counts()["telemetry"] == 1
    finally:
        spool.close()
    lines = [json.loads(x) for x in backup.read_text().splitlines() if x.strip()]
    assert [line["payload"]["a"] for line in lines] == [2, 3]


def _signal(mid, sid, value, ts, unit="rpm", dtype="float"):
    return {
        "MessageId": mid, "EquipmentId": "CMP_001",
        "EquipmentType": "cmp_polisher", "ProcessZone": "CMP",
        "RunId": "R2-BENCH",
        "Node": {"NodeId": "ns=4;s=Tool/x", "Value": value,
                 "SourceTimestamp": ts, "StatusCode": "Good",
                 "EngineeringUnits": unit, "DataType": dtype,
                 "SignalId": sid},
    }


def test_engine_worker_drains_on_detach(tmp_path):
    spool = MemorySpool(max_rows=100000, path=str(tmp_path / "spool.db"))
    svc = ForwardService(
        spool, lambda u, p, h: 200,
        ingest_url="http://sim/ingest", events_url="http://sim/events",
        arrivals_every=100)
    svc.current_run_id = "R2-BENCH"
    bundles = []
    eng = Test1Engine("R2-BENCH", "2026-12-22T01:00:00.000Z",
                      "2026-12-22T01:00:00.950Z",
                      on_bundle=bundles.append)
    svc.test1_engine = eng
    svc.attach_engine_worker()
    headers = {"run-id": "R2-BENCH"}
    try:
        assert svc.submit_signal(
            _signal("s0", "equipment_state", "PRODUCTIVE",
                    "2026-12-22T01:00:00.000Z", "enum", "string"),
            headers, "Kafka")
        assert svc.submit_signal(
            _signal("s1", "platen_speed_rpm", 90.0,
                    "2026-12-22T01:00:00.100Z"),
            headers, "Kafka")
        assert svc.submit_signal(
            _signal("s2", "platen_speed_rpm", 91.5,
                    "2026-12-22T01:00:00.500Z"),
            headers, "Kafka")
    finally:
        svc.detach_engine_worker()
    eng.finish(int(time.time() * 1000))
    assert len(bundles) == 1
    assert bundles[0]["Seq"] == 1
    assert bundles[0]["SampleCount"] == 2
    assert bundles[0]["State"] == "PRODUCTIVE"
    spool.close()
