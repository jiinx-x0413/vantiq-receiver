"""적재 스레드 (사양서 8절, 도식의 적재 큐 → 적재 스레드 → DB 벌크).

파이프라인은 DATABASE 값과 무관하게 동일하다:
- submit()은 절대 막지 않는다 (unbounded queue, 표본은 버리지 않음).
- 1초마다 또는 5만 행마다 flush한다
  (configs/receiver2.json db_bulk_rows/db_bulk_interval_s).
- flush 결과는 db.jsonl에 남긴다 (9절, backend 필드 포함).
- DATABASE=questdb(기본·권장) / cassandra / postgres 중 1개로 적재하고,
  주소 없음·인증 오류 등 어떤 실패도 스킵한다 (fail-open).
  판단·채점은 DB를 거치지 않는다.
"""
from __future__ import annotations

import queue
import threading


def _epoch_ms(iso) -> int:
    try:
        import datetime as _dt

        dt = _dt.datetime.fromisoformat(str(iso).replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=_dt.timezone.utc)
        return int(dt.timestamp() * 1000)
    except Exception:
        return 0


class LoadManager:
    def __init__(self, record_writer=None, run_id: str = "",
                 test: int = 1, addr: str = "",
                 bulk_rows: int = 50000,
                 interval_s: float = 1.0) -> None:
        from app.services.receiver2.db_backends import create_backend
        try:
            bulk_rows = int(bulk_rows or 50000)
        except Exception:
            bulk_rows = 50000
        self._q: queue.Queue = queue.Queue()  # (kind, payload) — 버리지 않음
        self._backend = create_backend(run_id=run_id, test=test,
                                       db_jsonl=record_writer)
        try:
            self._backend.start()
        except Exception:
            pass
        self._interval = max(float(interval_s or 1.0), 0.2)
        self._bulk_rows = max(bulk_rows, 1000)
        self.queued = 0
        self.flushed_rows = 0
        self.last_rec: dict = {}  # 마지막 flush 기록 (summary 박스용)
        self._pending_rows = 0  # 이번 flush 구간의 행수
        self._stop = threading.Event()
        self._worker = threading.Thread(target=self._loop, daemon=True,
                                        name="load-manager")

    @property
    def backend_name(self) -> str:
        try:
            return self._backend.name
        except Exception:
            return "?"

    def backend_status(self) -> dict:
        try:
            return self._backend.status()
        except Exception:
            return {}

    def saved_total(self) -> int:
        """Cumulative rows handed to the backend (flushed + pending).

        flushed_rows grows on each backend flush; _pending_rows counts
        rows written since the last flush (both the queued report path
        and the direct _DbSink signal path). Summary diffs this total.
        """
        return int(self.flushed_rows or 0) + int(self._pending_rows or 0)

    def start(self) -> None:
        self._worker.start()

    # -- 처리부 스레드에서 호출 (non-blocking) --
    def submit_report(self, report: dict, received_ms: int = 0) -> None:
        """시험1 묶음 보고서: Samples 전부 + Late + bundles행 (8절)."""
        self._q.put(("report", (report, received_ms)))
        self.queued += 1

    def submit_test2_body(self, body: dict, received_ms: int = 0) -> None:
        """시험2 묶음: Samples+Late 전부 (8절)."""
        self._q.put(("report2", (body, received_ms)))
        self.queued += 1

    def submit_event(self, event: dict) -> None:
        self._q.put(("event", event))
        self.queued += 1

    # -- 스레드 --
    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                kind, payload = self._q.get(timeout=self._interval)
            except queue.Empty:
                self._flush_count()
                continue
            try:
                self._convert(kind, payload)
            except Exception:
                pass
            finally:
                self._q.task_done()
            # 같은 wake에서 묶어 변환 — flush는 행수/시간 기준
            while True:
                try:
                    kind, payload = self._q.get_nowait()
                except queue.Empty:
                    break
                try:
                    self._convert(kind, payload)
                except Exception:
                    pass
                finally:
                    self._q.task_done()
                if self._pending_rows >= self._bulk_rows:
                    break
            if self._pending_rows >= self._bulk_rows:
                self._flush_count()
        # 종료 시 잔량
        try:
            while True:
                kind, payload = self._q.get_nowait()
                try:
                    self._convert(kind, payload)
                except Exception:
                    pass
                finally:
                    self._q.task_done()
        except queue.Empty:
            pass
        self._flush_count()

    def _flush_count(self) -> None:
        try:
            rec = self._backend.flush()
            self.last_rec = dict(rec)
            self.flushed_rows += sum(rec.get("Rows", {}).values())
        except Exception:
            pass
        finally:
            self._pending_rows = 0

    def _convert(self, kind: str, payload) -> None:
        if kind in ("report", "report2"):
            samples, bundles = self._report_rows(payload[0], payload[1])
            try:
                self._backend.write(samples, bundles, [])
            except Exception:
                pass
            self._pending_rows += len(samples) + len(bundles)
        elif kind == "event":
            ev = self._event_row(payload)
            try:
                self._backend.write([], [], [ev] if ev else [])
            except Exception:
                pass
            self._pending_rows += 1 if ev else 0

    def _report_rows(self, rep: dict, received_ms: int) -> tuple:
        samples: list = []
        eq = rep.get("EquipmentId", "")
        zone = rep.get("ProcessZone", "")
        etype = rep.get("EquipmentType", "")
        seq = int(rep.get("Seq", 0) or 0)
        pstart = _epoch_ms(rep.get("PeriodStart"))
        for sig in rep.get("Signals", []) or []:
            sid = sig.get("SignalId", "")
            for off, val in sig.get("Samples", []) or []:
                try:
                    samples.append({
                        "ts": pstart + int(off), "equipment": eq,
                        "zone": zone, "signal": sid, "value": val,
                        "late": 0, "received": received_ms or 0,
                        "etype": etype, "unit": sig.get("Unit", ""),
                        "message_id": f"{eq}:{sid}:{pstart + int(off)}"})
                except Exception:
                    continue
            for late in sig.get("Late", []) or []:
                try:
                    samples.append({
                        "ts": _epoch_ms(late.get("SourceTimestamp")),
                        "equipment": eq, "zone": zone, "signal": sid,
                        "value": late.get("Value"), "late": 1,
                        "received": received_ms or 0, "etype": etype,
                        "unit": sig.get("Unit", ""), "message_id": ""})
                except Exception:
                    continue
        for late in rep.get("Late", []) or []:
            try:
                samples.append({
                    "ts": _epoch_ms(late.get("SourceTimestamp")),
                    "equipment": eq, "zone": zone,
                    "signal": late.get("SignalId", ""),
                    "value": late.get("Value"), "late": 1,
                    "received": received_ms or 0, "etype": etype,
                    "unit": "", "message_id": ""})
            except Exception:
                continue
        bundles = [{
            "ts": pstart, "equipment": eq, "seq": seq,
            "state": rep.get("State", ""),
            "sample_count": int(rep.get("SampleCount", 0) or 0),
            "late_count": int(rep.get("LateCount", 0) or 0),
            "closed_by": rep.get("ClosedBy", "")}]
        return samples, bundles

    def _event_row(self, ev: dict) -> dict | None:
        try:
            ts_src = ev.get("DecidingTime") or ev.get("SourceTimestamp") or ""
            ts = _epoch_ms(ts_src)
            if not ts:
                return None
            return {"ts": ts, "event_id": ev.get("EventId", ""),
                    "rule": ev.get("RuleId") or ev.get("EventKind", ""),
                    "state": ev.get("State", ""),
                    "equipment": ev.get("CauseEquipmentId")
                    or ev.get("EquipmentId", "")}
        except Exception:
            return None

    def flush(self, timeout: float = 15.0) -> None:
        self._q.join()
        self._flush_count()

    def stop(self) -> None:
        self._stop.set()
        self._worker.join(timeout=10)
        self._flush_count()
        try:
            self._backend.stop()
        except Exception:
            pass

    def depth(self) -> int:
        try:
            pending = self._backend.pending()
        except Exception:
            pending = 0
        return self._q.qsize() + pending
