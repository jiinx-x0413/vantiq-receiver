"""Boxed operational summary (app/services/summary.py), relayserver parity."""

from __future__ import annotations

import logging
import time
from types import SimpleNamespace

from app.services.summary import (
    SummaryLogger,
    build_summary,
    format_status_table,
    snapshot_from_composition,
)


def test_format_status_table_exact():
    table = format_status_table(
        {"mode": "test1", "src": "kafka,mqtt,rest@192.168.0.169",
         "db": "save", "out": "sim@127.0.0.1:3000"},
        {"recv_delta": 18234, "recv_total": 3899629,
         "save_n": 512, "load_n": 0,
         "sent_delta": 5120, "sent_total": 3897910,
         "drop_delta": 0, "drop_total": 79685,
         "failed": 0, "retried": 12, "depth": 0,
         "tps": 221.9, "p95": 6.4, "anomaly": 0,
         "proto_hit": ["kafka"]})
    inner = 82  # widest cell (row1) at these values; pinned width

    def line(text):
        return "| " + text.ljust(inner) + " |"

    bb = "+" + "-" * (inner + 2) + "+"
    expected = "\n".join((
        "",
        bb,
        line("receiver summary [test1]"),
        line("SRC:kafka,mqtt,rest@192.168.0.169 -> DB:save -> "
             "OUT:sim@127.0.0.1:3000"),
        line("kafka ■ | mqtt ㅁ | rest ㅁ | vantiq ㅁ"),
        bb,
        line("in +18234 (3.90M) | save Y(512) | load -(0) | "
             "sent +5120 (3.90M) | drop +0 (79.7K)"),
        line("fail 0 | retry 12 | depth 0 | tps 221.9 | p95 6.4ms | "
             "anomaly 0"),
        bb,
    ))
    assert table == expected


def test_format_status_table_idle_defaults():
    table = format_status_table(
        {"mode": "receive", "src": "kafka,mqtt,rest@192.0.2.1|192.0.2.2",
         "db": "off", "out": "sim@127.0.0.1:3000"},
        {})
    lines = table.split("\n")
    assert len(lines) == 9
    assert lines[0] == ""
    assert "receiver summary [receive]" in lines[2]
    assert "DB:off" in lines[3]
    assert "kafka ㅁ | mqtt ㅁ | rest ㅁ | vantiq ㅁ" in lines[4]
    assert "save -(0)" in lines[6] and "sent +0 (0)" in lines[6]
    assert "anomaly 0" in lines[7]
    assert lines[1] == lines[5] == lines[8]
    assert len(set(len(l) for l in lines[1:])) == 1


def _snapshot(**over):
    snap = {
        "mode": "test1", "src": "kafka,mqtt,rest@192.0.2.1",
        "out": "sim@127.0.0.1:3000", "db_enabled": True,
        "recv_total": 1000, "sent_total": 900, "drop_total": 10,
        "failed_total": 3, "retried_total": 20, "depth": 7,
        "p95": 12.5, "anomaly": 4, "save_total": 800, "load_total": 0,
        "proto_counts": {"kafka": 600, "mqtt": 300, "rest": 100,
                         "vantiq": 0},
    }
    snap.update(over)
    return snap


def test_build_summary_first_tick_zero_deltas():
    table, nxt, route, vals = build_summary(_snapshot(), None,
                                            interval_s=5.0)
    assert vals["recv_delta"] == 0 and vals["sent_delta"] == 0
    assert vals["save_n"] == 0 and vals["proto_hit"] == []
    assert vals["tps"] == 0.0 and vals["failed"] == 0
    assert route["db"] == "-"  # enabled but no interval save yet
    assert nxt["recv"] == 1000 and nxt["proto_kafka"] == 600
    assert "in +0 (1.0K)" in table


def test_build_summary_deltas_proto_hit_and_tps():
    _t, prev, _r, _v = build_summary(_snapshot(), None, interval_s=5.0)
    snap2 = _snapshot(recv_total=1100, sent_total=950, drop_total=15,
                      failed_total=5, retried_total=32, save_total=850,
                      proto_counts={"kafka": 690, "mqtt": 300,
                                    "rest": 100, "vantiq": 0},
                      depth=3, p95=20.0, anomaly=6)
    table, _nxt, route, vals = build_summary(snap2, prev, interval_s=5.0)
    assert vals["recv_delta"] == 100
    assert vals["sent_delta"] == 50
    assert vals["tps"] == 10.0  # 50 sent / 5s
    assert vals["save_n"] == 50 and route["db"] == "save"
    assert vals["failed"] == 2 and vals["retried"] == 12
    assert vals["drop_delta"] == 5
    assert vals["proto_hit"] == ["kafka"]  # mqtt/rest idle this tick
    assert "kafka ■ | mqtt ㅁ | rest ㅁ | vantiq ㅁ" in table
    assert "anomaly 6" in table


def test_build_summary_db_off_and_counter_reset_clamp():
    _t, prev, _r, _v = build_summary(_snapshot(), None, interval_s=5.0)
    # DB disabled: save cell stays off even though the total moved.
    _t, _n, route, vals = build_summary(
        _snapshot(db_enabled=False, save_total=5000), prev, interval_s=5.0)
    assert route["db"] == "off" and vals["save_n"] == 0
    # Sink replaced per run: cumulative resets below the baseline.
    _t, _n, route, vals = build_summary(
        _snapshot(save_total=10), prev, interval_s=5.0)
    assert vals["save_n"] == 0 and route["db"] == "-"


class _StubForwarder:
    def __init__(self):
        self._stats = {
            "received_telemetry": 100, "received_events": 2,
            "sent_telemetry": 90, "sent_events": 1,
            "dlq": 3, "retries": 7,
            "spool": {"telemetry": 5, "event": 1},
        }
        self._counters = {
            "received_by_protocol": {"Kafka": 60, "MQTT": 40, "REST": 0},
            "other_run": 1,
        }

    def stats(self):
        return dict(self._stats)

    def snapshot_counters(self):
        return {"received_by_protocol": dict(
            self._counters["received_by_protocol"]),
            "other_run": self._counters["other_run"]}

    def p95_latency_ms(self):
        return 12.5


class _StubComp:
    def __init__(self, forwarder):
        self.forwarder = forwarder
        self.gateway_ingress = SimpleNamespace(queue_depth=4)
        self.db_sink = None
        self.ingest_url = "http://127.0.0.1:3000/api/ingest"
        self.control = SimpleNamespace(run_id="")
        self.lanes = None

    def lanes_stats(self):
        return {"_mqtt_dropped_topic": 3}


def test_snapshot_maps_forwarder_counters(monkeypatch):
    monkeypatch.setenv("SENDER", "192.0.2.1")
    monkeypatch.setenv("EDGE", "192.0.2.2")
    comp = _StubComp(_StubForwarder())
    comp.lanes = SimpleNamespace(test=2)
    snap = snapshot_from_composition(comp)
    assert snap["mode"] == "test2"
    assert snap["src"] == "kafka,mqtt,rest@192.0.2.2"
    assert snap["out"] == "sim@127.0.0.1:3000"
    assert snap["recv_total"] == 102  # telemetry + events
    assert snap["sent_total"] == 91
    assert snap["drop_total"] == 3 + 1 + 3  # dlq + other_run + mqtt topic
    assert snap["failed_total"] == 3 and snap["retried_total"] == 7
    assert snap["depth"] == 5 + 1 + 4  # spool + ingress queue
    assert snap["anomaly"] == 2 and snap["p95"] == 12.5
    assert snap["db_enabled"] is False
    assert snap["proto_counts"] == {"kafka": 60, "mqtt": 40, "rest": 0,
                                     "vantiq": 0}


def test_snapshot_db_sink_saved_total_paths():
    fwd = _StubForwarder()

    class NewSink:
        def saved_total(self):
            return 77

    comp = _StubComp(fwd)
    comp.db_sink = NewSink()
    assert snapshot_from_composition(comp)["save_total"] == 77
    assert snapshot_from_composition(comp)["db_enabled"] is True

    class OldSink:  # pre-saved_total sink: fall back to lm counters
        _lm = SimpleNamespace(flushed_rows=10, _pending_rows=2)

    comp.db_sink = OldSink()
    assert snapshot_from_composition(comp)["save_total"] == 12


def test_summary_logger_ticks_and_logs(monkeypatch, caplog):
    monkeypatch.setenv("SENDER", "192.0.2.1")
    monkeypatch.setenv("EDGE", "192.0.2.2")
    clock = [1000.0]
    monkeypatch.setattr(time, "monotonic", lambda: clock[0])

    fwd = _StubForwarder()
    comp = _StubComp(fwd)
    logger = SummaryLogger(interval_s=5.0)

    with caplog.at_level(logging.INFO, logger="receiver.summary"):
        first = logger.tick(comp)
    assert "receiver summary [receive]" in first
    assert "SRC:kafka,mqtt,rest@192.0.2.1|192.0.2.2 -> DB:off" in first
    assert "kafka ㅁ" in first
    assert [r.message for r in caplog.records] == [first]

    # Kafka delivers 10, sim acks 5, one more retry: interval = 5s.
    fwd._stats["received_telemetry"] += 10
    fwd._stats["sent_telemetry"] += 5
    fwd._stats["retries"] += 1
    fwd._counters["received_by_protocol"]["Kafka"] += 10
    clock[0] += 5.0
    with caplog.at_level(logging.INFO, logger="receiver.summary"):
        second = logger.tick(comp)
    assert "kafka ■ | mqtt ㅁ | rest ㅁ | vantiq ㅁ" in second
    assert "in +10 (112)" in second
    assert "sent +5 (96)" in second
    assert "tps 1.0" in second  # 5 sent / 5s interval


def test_p95_latency_ms_percentile_and_recording(tmp_path):
    from app.services.forwarder.service import ForwardService
    from app.services.forwarder.spool import Spool

    spool = Spool(str(tmp_path / "spool.db"))
    calls = []

    def poster(url, payload, headers):
        calls.append(payload)
        return 200

    svc = ForwardService(spool, poster,
                         ingest_url="http://sim/ingest",
                         events_url="http://sim/events", interval_s=0.02)
    try:
        assert svc.p95_latency_ms() == 0.0
        with svc._latency_lock:
            svc._send_latency_ms.extend(float(i) for i in range(1, 101))
        assert svc.p95_latency_ms() == 95.0

        svc._send_latency_ms.clear()
        assert svc.submit_signal({
            "MessageId": "m1", "EquipmentId": "CMP_001",
            "EquipmentType": "cmp", "ProcessZone": "CMP",
            "Node": {"Value": 1.0,
                     "SourceTimestamp": "2026-12-22T01:00:00.100Z",
                     "EngineeringUnits": "rpm", "DataType": "float",
                     "SignalId": "speed"},
        }, {}, "Kafka")
        svc.start()
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            if spool.counts()["telemetry"] == 0:
                break
            time.sleep(0.01)
        assert spool.counts()["telemetry"] == 0
        assert calls, "poster never called"
        assert len(svc._send_latency_ms) >= 1
        assert svc.p95_latency_ms() >= 0.0
    finally:
        svc.stop()
        spool.close()


def test_db_sink_saved_total_delegates():
    from app.composition import _DbSink

    class Lm:
        def saved_total(self):
            return 42

    assert _DbSink(Lm()).saved_total() == 42

    class BoomLm:
        def saved_total(self):
            raise RuntimeError("boom")

    assert _DbSink(BoomLm()).saved_total() == 0  # fail-open


def test_summary_interval_env(monkeypatch):
    from app.composition import _summary_interval_s
    from app.services.summary import SummaryLogger as SL

    monkeypatch.setenv("RECEIVER_SUMMARY_INTERVAL_S", "2.5")
    assert _summary_interval_s() == 2.5
    monkeypatch.setenv("RECEIVER_SUMMARY_INTERVAL_S", "junk")
    assert _summary_interval_s() == 5.0
    monkeypatch.delenv("RECEIVER_SUMMARY_INTERVAL_S", raising=False)
    assert _summary_interval_s() == 5.0
    assert SL(interval_s=0).interval_s == 0.05  # floor, relayserver parity
