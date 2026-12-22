"""Durable spool: the lossless core of the forwarder.

Contract: once enqueue_and_wait returns True the rows survive a
process restart (reopen) until ack()ed; take() is in insertion
order; ack removes exactly those rows; capacity backpressure
reports False instead of dropping.
"""

from __future__ import annotations

import pytest

from app.services.forwarder.spool import Spool


def _msg(i):
    return {"message_id": f"m{i}", "equipment_id": "CMP_001",
            "signal_id": "s", "value": i}


def test_enqueue_take_ack_roundtrip(tmp_path):
    spool = Spool(str(tmp_path / "spool.db"))
    try:
        assert spool.enqueue_and_wait("telemetry", [_msg(1), _msg(2)],
                                      timeout_s=2.0)
        rows = spool.take("telemetry", 10)
        assert [r[1]["message_id"] for r in rows] == ["m1", "m2"]
        spool.ack("telemetry", [r[0] for r in rows])
        assert spool.take("telemetry", 10) == []
        assert spool.counts()["telemetry"] == 0
    finally:
        spool.close()


def test_unacked_rows_survive_reopen(tmp_path):
    path = str(tmp_path / "spool.db")
    spool = Spool(path)
    assert spool.enqueue_and_wait("telemetry", [_msg(7)], timeout_s=2.0)
    spool.close()  # simulate crash/restart without ack
    spool2 = Spool(path)
    try:
        rows = spool2.take("telemetry", 10)
        assert [r[1]["message_id"] for r in rows] == ["m7"]
    finally:
        spool2.close()


def test_kinds_are_independent(tmp_path):
    spool = Spool(str(tmp_path / "spool.db"))
    try:
        assert spool.enqueue_and_wait("event", [{"event_id": "e1"}],
                                      timeout_s=2.0)
        assert spool.take("telemetry", 10) == []
        assert len(spool.take("event", 10)) == 1
    finally:
        spool.close()


def test_capacity_reports_backpressure_instead_of_dropping(tmp_path):
    spool = Spool(str(tmp_path / "spool.db"), max_rows=3)
    try:
        assert spool.enqueue_and_wait(
            "telemetry", [_msg(1), _msg(2), _msg(3)], timeout_s=2.0)
        # Full: must refuse (False), never silently drop or grow past cap.
        assert not spool.enqueue_and_wait(
            "telemetry", [_msg(4)], timeout_s=0.2)
        rows = spool.take("telemetry", 10)
        assert [r[1]["message_id"] for r in rows] == ["m1", "m2", "m3"]
    finally:
        spool.close()
