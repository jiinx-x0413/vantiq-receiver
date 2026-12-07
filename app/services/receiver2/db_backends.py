"""적재 백엔드 분기 (DATABASE 선택, 파이프라인 동일).

- DATABASE=questdb (기본): QuestDBService (ILP 벌크, samples/bundles/events).
- DATABASE=cassandra: 레거시 CassandraService 그대로 (samples만).
- DATABASE=postgres: 레거시 PostgresService 그대로 (samples만).
- 레거시 모듈은 수정하지 않는다. samples 저장은 save()만 쓰고
  load()/save_and_load()는 호출하지 않는다 (2차는 로깅 전용, 8절).
- 주소 없음·인증 오류 등 어떤 실패도 스킵한다 (fail-open).
  판단·채점은 DB를 거치지 않는다.

행 형식 (LoadManager가 변환, 백엔드는 그대로 받음):
- sample: {ts, equipment, zone, signal, value, late, received,
            etype, unit, message_id}
- bundle: {ts, equipment, seq, state, sample_count, late_count, closed_by}
- event: {ts, event_id, rule, state, equipment}
"""
from __future__ import annotations

import asyncio
import os


def selected_backend() -> str:
    raw = (os.getenv("DATABASE", "") or "").strip().lower()
    if not raw:
        return "questdb"  # 2차 기본 (8절 권장안)
    if raw in ("questdb", "quest db"):
        return "questdb"
    if raw == "cassandra":
        return "cassandra"
    if raw in ("postgres", "postgresql"):
        return "postgres"
    return "questdb"  # 모르면 권장안으로 fail-open


class QuestDBBackend:
    """samples/bundles/events 전부 적재."""

    name = "questdb"

    def __init__(self, run_id: str = "", test: int = 1,
                 db_jsonl=None) -> None:
        from app.services.questdb import QuestDBService
        self._svc = QuestDBService(run_id=run_id, test=test,
                                   db_jsonl=db_jsonl)

    def start(self) -> dict:
        try:
            return self._svc.initialize()
        except Exception:
            return {"ok": False, "reason": "init-error"}

    def write(self, samples: list, bundles: list, events: list) -> None:
        try:
            self._svc.write_samples(samples)
            self._svc.write_bundles(bundles)
            self._svc.write_events(events)
        except Exception:
            pass

    def flush(self) -> dict:
        try:
            return self._svc.flush()
        except Exception:
            return {"Rows": {"samples": 0, "bundles": 0, "events": 0},
                    "Ms": 0.0, "skipped": "flush-error"}

    def stop(self) -> None:
        try:
            self._svc.close_sync()
        except Exception:
            pass

    def pending(self) -> int:
        try:
            return self._svc.pending()
        except Exception:
            return 0

    def status(self) -> dict:
        try:
            return self._svc.status()
        except Exception:
            return {"backend": "questdb", "available": False}


class _LegacyBackend:
    """cassandra/postgres 공용: 레거시 서비스 그대로, samples만 save().

    bundles/events는 해당 스키마에 테이블이 없어 파일 기록(JSONL)으로만
    남기고 Rows에 0으로 보고한다 (db.jsonl backend/note에 명시).
    """

    name = "legacy"
    _kind = "cassandra"  # 서브클래스가 지정

    def __init__(self, run_id: str = "", test: int = 1,
                 db_jsonl=None) -> None:
        self._run_id = run_id
        self._test = test
        self._db_jsonl = db_jsonl
        self._svc = None
        self._ok = False
        self._reason = "not-initialized"
        self._seq: dict = {}  # stream별 seq (TelemetryPoint 필수)
        self._n_samples = 0  # 이번 flush 구간의 저장 건수
        self._ms = 0.0  # 이번 flush 구간의 저장 소요 ms
        self._loop = None  # 레거시 async 전용 루프 (1개 고정)
        self._loop_thread = None

    # -- 서브클래스 --
    def _construct(self):
        raise NotImplementedError

    def _batch_size(self) -> int:
        try:
            return max(1, int(self._svc.max_batch_size))
        except Exception:
            return 1000

    def start(self) -> dict:
        try:
            self._svc = self._construct()
        except Exception as exc:
            self._finish(False, f"construct: {type(exc).__name__}")
            return {"ok": False, "reason": self._reason}
        # 레거시 서비스의 asyncio.Lock 등이 한 루프에 묶이므로
        # init/save/close를 모두 같은 전용 루프에서 돌린다.
        try:
            import asyncio as _aio
            import threading as _th
            loop = _aio.new_event_loop()
            self._loop = loop
            self._loop_thread = _th.Thread(target=loop.run_forever,
                                           daemon=True,
                                           name=f"db-{self._kind}-loop")
            self._loop_thread.start()
            fut = _aio.run_coroutine_threadsafe(self._svc.initialize(),
                                                loop)
            fut.result(timeout=30)
        except Exception as exc:
            name = type(exc).__name__.lower()
            if "auth" in name or "unauthorized" in name:
                self._finish(False, "auth")
            else:
                self._finish(False, f"unreachable: {type(exc).__name__}")
            try:
                self._shutdown_loop()
            except Exception:
                pass
            return {"ok": False, "reason": self._reason}
        self._finish(True, "")
        return {"ok": True, "backend": self._kind}

    def _shutdown_loop(self) -> None:
        loop, th = self._loop, self._loop_thread
        self._loop, self._loop_thread = None, None
        if loop is not None:
            try:
                loop.call_soon_threadsafe(loop.stop)
            except Exception:
                pass
        if th is not None:
            try:
                th.join(timeout=5)
            except Exception:
                pass
        if loop is not None:
            try:
                loop.close()
            except Exception:
                pass

    def _finish(self, ok: bool, reason: str) -> None:
        self._ok = ok
        self._reason = reason

    def _point(self, r: dict):
        from app.services.telemetry.models import (
            Quality, StreamId, TelemetryPoint)
        key = (r["equipment"], r["signal"])
        seq = self._seq.get(key, 0)
        self._seq[key] = seq + 1
        val = r.get("value")
        if not isinstance(val, (float, int, str, bool)) or val is None:
            val = str(val)
        return TelemetryPoint(
            stream=StreamId(equipment_id=str(r["equipment"]),
                            signal_id=str(r["signal"])),
            equipment_type=str(r.get("etype") or "unknown"),
            event_time=int(r["ts"]), seq=seq,
            message_id=str(r.get("message_id")
                           or f"{r['equipment']}:{r['signal']}:{r['ts']}"),
            value=val, unit=str(r.get("unit") or ""),
            quality=Quality.GOOD, source="RECEIVER2")

    def write(self, samples: list, bundles: list, events: list) -> None:
        if not self._ok or self._svc is None:
            return
        try:
            points = [self._point(r) for r in samples]
        except Exception:
            points = []
        if not points:
            return
        import time as _t
        t0 = _t.perf_counter()
        stored = 0
        try:
            import asyncio as _aio
            if self._loop is not None:
                fut = _aio.run_coroutine_threadsafe(
                    self._save_chunks(points), self._loop)
                stored = int(fut.result(timeout=15) or 0)
            self._n_samples += stored
        except Exception:
            pass  # 실패해도 스킵 (fail-open)
        finally:
            self._ms += (_t.perf_counter() - t0) * 1000.0

    async def _save_chunks(self, points: list) -> int:
        """실제 저장된 행수만 반환 (실패분은 0, 정직한 Rows 보고)."""
        stored = 0
        size = self._batch_size()
        for i in range(0, len(points), size):
            try:
                res = await self._svc.save(points[i:i + size])
                stored += int(getattr(res, "stored", 0) or 0)
            except Exception:
                continue  # 청크 실패는 버리고 다음 (skip)
        return stored

    def flush(self) -> dict:
        import time as _t
        rec = {"Rows": {"samples": self._n_samples, "bundles": 0,
                        "events": 0},
               "Ms": round(self._ms, 3), "backend": self._kind,
               "note": ("samples-only; bundles/events are file-logged "
                        "(no such table in legacy schema)")}
        self._n_samples = 0
        self._ms = 0.0
        if not self._ok:
            rec["skipped"] = self._reason
        try:
            stamp = _t.strftime("%Y-%m-%DT%H:%M:%SZ", _t.gmtime())
            if self._db_jsonl is not None:
                self._db_jsonl.append("db.jsonl", {**rec, "Time": stamp})
        except Exception:
            pass
        return rec

    def stop(self) -> None:
        try:
            if self._svc is not None and self._loop is not None:
                import asyncio as _aio
                fut = _aio.run_coroutine_threadsafe(self._svc.close(),
                                                    self._loop)
                try:
                    fut.result(timeout=10)
                except Exception:
                    pass
        except Exception:
            pass
        try:
            self._shutdown_loop()
        except Exception:
            pass

    def pending(self) -> int:
        return 0

    def status(self) -> dict:
        return {"backend": self._kind, "available": self._ok,
                "reason": self._reason}


class CassandraBackend(_LegacyBackend):
    name = "cassandra"
    _kind = "cassandra"

    def _construct(self):
        from app.services.cassandra import CassandraService
        return CassandraService()


class PostgresBackend(_LegacyBackend):
    name = "postgres"
    _kind = "postgres"

    def _construct(self):
        from app.services.postgres import PostgresService
        return PostgresService()


def create_backend(run_id: str = "", test: int = 1, db_jsonl=None):
    """DATABASE에 따라 백엔드 1개 생성 (미접속). 호출자가 start()."""
    kind = selected_backend()
    if kind == "cassandra":
        return CassandraBackend(run_id=run_id, test=test, db_jsonl=db_jsonl)
    if kind == "postgres":
        return PostgresBackend(run_id=run_id, test=test, db_jsonl=db_jsonl)
    return QuestDBBackend(run_id=run_id, test=test, db_jsonl=db_jsonl)
