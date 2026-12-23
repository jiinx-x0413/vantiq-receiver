"""Spool backup/clear used by the opt-in clear-on-run-start path."""

from __future__ import annotations

from app.services.forwarder.spool import Spool


def test_backup_then_clear(tmp_path):
    spool = Spool(str(tmp_path / "spool.db"))
    try:
        assert spool.enqueue_and_wait(
            "telemetry", [{"a": 1}, {"a": 2}, {"a": 3}])
        backup = tmp_path / "spool-backup-test.db"
        spool.backup_to(backup)
        assert spool.clear_all() == 3
        assert spool.counts() == {"telemetry": 0, "event": 0}
        assert spool.pending() == 0
        # Intake works again after clear.
        assert spool.enqueue_and_wait("telemetry", [{"a": 4}])
        assert spool.counts()["telemetry"] == 1
    finally:
        spool.close()

    restored = Spool(str(backup))
    try:
        assert restored.counts()["telemetry"] == 3
    finally:
        restored.close()
