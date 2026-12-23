"""Composition root — 무판정 중계 전용 배선.

Wires only: RunControl (시험 제어), ForwardService (스풀+sim 전송),
broker lanes (시험별 Kafka/MQTT), gateway ingress fallback
(비opcua 형상 정규화 → forwarder). 판정·DB적재·기록은 없다.
"""

from __future__ import annotations

import asyncio
import logging
import os
import threading
from pathlib import Path
from typing import Any, Optional

log = logging.getLogger("receiver.composition")

SUMMARY_INTERVAL_S = 5.0


def _summary_interval_s() -> float:
    """Boxed summary cadence (RECEIVER_SUMMARY_INTERVAL_S, default 5s)."""
    try:
        return float(os.getenv("RECEIVER_SUMMARY_INTERVAL_S",
                                 str(SUMMARY_INTERVAL_S)) or SUMMARY_INTERVAL_S)
    except (TypeError, ValueError):
        return SUMMARY_INTERVAL_S

_composition: Optional["ReceiverComposition"] = None


def db_enabled() -> bool:
    """DATABASE_ENABLED 게이트 (기본 꺼짐 = passthrough 전용)."""
    return str(os.getenv("DATABASE_ENABLED", "") or "").strip().lower() in (
        "1", "true", "yes", "on")


class _DbSink:
    """Forwarder hook -> LoadManager (fail-open, 스풀 뒤에서 호출됨)."""

    def __init__(self, load_manager, record_writer=None) -> None:
        self._lm = load_manager
        self._writer = record_writer

    def saved_total(self) -> int:
        """Cumulative DB rows attempted (summary save cell; fail-open 0)."""
        try:
            return int(self._lm.saved_total())
        except Exception:
            return 0

    def on_signal(self, msg: dict, body=None) -> None:
        try:
            import time as _time

            from app.services.receiver2.load_manager import _epoch_ms

            zone = ""
            try:
                zone = str((body or {}).get("ProcessZone") or "")
            except Exception:
                zone = ""
            row = {
                "ts": _epoch_ms(msg.get("event_time", "")),
                "equipment": msg.get("equipment_id", ""),
                "zone": zone,
                "signal": msg.get("signal_id", ""),
                "value": msg.get("value"),
                "late": 0,
                "received": int(_time.time() * 1000),
                "etype": msg.get("equipment_type", ""),
                "unit": msg.get("unit", ""),
                "message_id": msg.get("message_id", ""),
            }
            self._lm._backend.write([row], [], [])
            self._lm._pending_rows += 1
        except Exception:
            pass

    def on_report(self, body) -> None:
        try:
            import time as _time

            self._lm.submit_test2_body(
                body, received_ms=int(_time.time() * 1000))
        except Exception:
            pass

    def on_event(self, body) -> None:
        try:
            self._lm.submit_event(body)
        except Exception:
            pass

    def stop(self) -> None:
        try:
            self._lm.flush()
        except Exception:
            pass
        try:
            self._lm.stop()
        except Exception:
            pass
        try:
            if self._writer is not None:
                self._writer.close()
        except Exception:
            pass


class ReceiverComposition:
    def __init__(self, results_dir: str = "") -> None:
        from app.services.receiver2.control import RunControl

        env_dir = str(os.getenv("RESULTS_DIR2", "") or "").strip()
        self.results_dir = str(results_dir or env_dir or "./results")
        self.control = RunControl(results_dir=self.results_dir)
        self._run_baseline: dict = {}
        self.cpu_sampler = None
        self.forwarder = None  # startup 시 생성
        self.spool = None
        self.gateway_ingress = None
        self.lanes = None  # LaneManager (시험별 broker lane)
        self.test1_engine = None  # 시험1 묶음·판정 엔진 (Test1Engine)
        self._engine_stop = None
        self._engine_thread = None
        self.db_sink = None
        self.log_sink = None
        self.ingest_url = ""  # startup 시 확정 (요약 OUT:sim@host:port용)
        self._started = False
        # serve_all runs lifespan on 3 server threads concurrently;
        # serialize startup/shutdown so exactly one wins (a second
        # Spool on the same DB dies with "database is locked" and
        # silently kills that port's uvicorn).
        self._lifecycle_lock = threading.Lock()

    async def startup(self) -> None:
        with self._lifecycle_lock:
            if self._started:
                return  # 3포트 serve_all에서 lifespan이 3번 돌므로 1회만
            self._started = True
            await self._startup_locked()

    async def _startup_locked(self) -> None:
        # plan_hash 결선 (422 PlanHashMismatch용, 11.1절)
        try:
            import json as _json
            from pathlib import Path as _Path
            conf = _json.loads((_Path(__file__).resolve().parent.parent
                                / "configs" / "receiver2.json").read_text(
                                    encoding="utf-8"))
            if conf.get("plan_hash"):
                self.control.plan_hash = str(conf["plan_hash"])
        except Exception:
            pass

        from app.services.forwarder.service import ForwardService
        from app.services.forwarder.spool import MemorySpool, Spool

        spool_path = os.getenv("RECEIVER_SPOOL_PATH",
                               str(Path(self.results_dir) / "spool.db"))
        Path(spool_path).parent.mkdir(parents=True, exist_ok=True)
        try:
            max_rows = int(os.getenv("RECEIVER_SPOOL_MAX_ROWS",
                                     "500000") or 500000)
        except Exception:
            max_rows = 500_000
        # 속도 우선 기본값은 인메모리 스풀이다. SQLite 스풀은
        # RECEIVER_SPOOL_BACKEND=sqlite 로 되돌릴 수 있다 (무손실 복원 포함).
        _backend = (os.getenv("RECEIVER_SPOOL_BACKEND", "memory")
                    or "memory").strip().lower()
        if _backend == "sqlite":
            self.spool = Spool(spool_path, max_rows=max_rows)
        else:
            self.spool = MemorySpool(max_rows=max_rows, path=spool_path)
        ingest_url = (os.getenv("PRODUCT_INGEST_URL", "")
                      or os.getenv("OMNIVERSE_INGEST_URL", "")
                      or "http://127.0.0.1:3000/api/ingest")
        events_url = (os.getenv("PRODUCT_EVENTS_URL", "")
                      or ingest_url.replace("/api/ingest", "/api/events"))
        self.ingest_url = ingest_url
        try:
            arrivals_every = int(
                os.getenv("RECEIVER_ARRIVALS_EVERY", "100") or 100)
        except Exception:
            arrivals_every = 100
        self.forwarder = ForwardService(
            self.spool,
            ingest_url=ingest_url,
            events_url=events_url,
            token=os.getenv("ISAACSIM_API_TOKEN", ""),
            arrivals_every=arrivals_every,
        )
        self.forwarder.start()
        self._open_log_sink(None)  # nostart: 기록은 회차 전부터

        from app.services.gateway_ingest.ingress_service import (
            GatewayIngressService,
        )

        ingress = GatewayIngressService(
            publish=self._forward_point,
            epoch_base=int(__import__("time").time() * 1000),
        )
        await ingress.start()
        self.gateway_ingress = ingress
        self._summary_task = asyncio.create_task(self._summary_loop())
        log.info("receiver startup: forwarder lane open (spool=%s)",
                 spool_path)

    def _forward_point(self, point: Any) -> None:
        """gateway 정규화 포인트 → forwarder 제출 (opcua Body 재구성).

        원형 fast-path는 main._gateway_submit이 먼저 처리하고,
        이 경로는 비표준 형상 폴백이다. run-id는 헤더로 보존한다.
        """
        if self.forwarder is None:
            return
        stream = getattr(point, "stream", None)
        equipment_id = getattr(stream, "equipment_id", None)
        signal_id = getattr(stream, "signal_id", None)
        value = getattr(point, "value", None)
        if equipment_id is None or signal_id is None:
            return
        if isinstance(value, bool):
            dtype = "boolean"
        elif isinstance(value, int):
            dtype = "integer"
        elif isinstance(value, float):
            dtype = "float"
        else:
            dtype = "string"
        import datetime as _dt

        ts = getattr(point, "event_time", 0)
        try:
            iso = (_dt.datetime(1970, 1, 1, tzinfo=_dt.timezone.utc)
                   + _dt.timedelta(milliseconds=int(ts))).isoformat(
                        timespec="milliseconds").replace("+00:00", "Z")
        except Exception:
            iso = str(ts)
        source = str(getattr(point, "source", "") or "").lower()
        protocol = {"kafka": "Kafka", "mqtt": "MQTT"}.get(source, "REST")
        run_id = getattr(point, "run_id", None) or getattr(point, "runId", None)
        headers: dict = {}
        if run_id:
            headers["run-id"] = str(run_id)
        elif self.control.run_id:
            headers["run-id"] = self.control.run_id
        body = {
            "MessageId": str(getattr(point, "message_id", "")
                             or f"{equipment_id}:{signal_id}:{ts}"),
            "EquipmentId": equipment_id,
            "EquipmentType": str(getattr(point, "equipment_type", "") or ""),
            "ProcessZone": str(getattr(point, "process_zone", "") or ""),
            "RunId": headers.get("run-id", self.control.run_id),
            "Node": {
                "SignalId": signal_id,
                "Value": value,
                "SourceTimestamp": iso,
                "EngineeringUnits": str(getattr(point, "unit", "") or ""),
                "DataType": dtype,
            },
        }
        self.forwarder.submit_signal(body, headers, protocol)

    async def shutdown(self) -> None:
        with self._lifecycle_lock:
            if not self._started:
                return
            self._started = False
            await self._shutdown_locked()

    async def _shutdown_locked(self) -> None:
        # 워커부터 정리: 새 수신을 막고 엔진 큐를 비운 뒤 싱크를 닫는다.
        try:
            self._finish_test1_engine()
        except Exception:
            pass
        try:
            self.stop_lanes()
        except Exception:
            pass
        task = getattr(self, "_summary_task", None)
        if task is not None:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        try:
            if self.gateway_ingress is not None:
                await self.gateway_ingress.stop()
        except Exception:
            pass
        try:
            self._close_db_sink()
        except Exception:
            pass
        try:
            self._close_log_sink()
        except Exception:
            pass
        try:
            if self.forwarder is not None:
                self.forwarder.stop()
        except Exception:
            pass
        try:
            if self.spool is not None:
                self.spool.close()
        except Exception:
            pass

    async def _summary_loop(self) -> None:
        # Boxed operational summary (app/services/summary.py, relayserver
        # parity): one log record per interval to the terminal (+ the
        # RECEIVER_LOG_FILE handler when run.bat sets it). Fail-open: a
        # broken tick warns once and the loop keeps the relay alive.
        from app.services.summary import SummaryLogger

        summary = SummaryLogger(interval_s=_summary_interval_s())
        while True:
            try:
                await asyncio.sleep(summary.interval_s)
            except asyncio.CancelledError:
                break
            try:
                summary.tick(self)
            except Exception:
                log.warning("summary failed", exc_info=True)

    # -- 기록 싱크 (arrivals/counts/events/errors; RECEIVER_LOG_ENABLED) -----
    def _open_log_sink(self, run_id: str | None) -> None:
        self._close_log_sink()
        if self.forwarder is None:
            return
        if str(os.getenv("RECEIVER_LOG_ENABLED", "1") or "").strip().lower() in (
                "0", "false", "no", "off"):
            return
        try:
            from app.services.forwarder.log_sink import ReceiverLogSink

            try:
                interval_s = float(
                    os.getenv("RECEIVER_COUNTS_INTERVAL_S", "1.0") or 1.0)
            except Exception:
                interval_s = 1.0
            if run_id:
                run_name = run_id
            else:
                import datetime as _dt
                run_name = "nostart-" + _dt.datetime.now().strftime(
                    "%Y%m%d-%H%M%S")
            run_dir = Path(self.results_dir) / run_name
            sink = ReceiverLogSink(run_dir, self.forwarder, self.spool,
                                   interval_s=interval_s)
            sink.start()
            self.log_sink = sink
            self.forwarder.log_sink = sink
            # cpu.jsonl (2s cadence) rides the same record writer.
            try:
                from app.services.receiver2.cpu_sampler import CpuSampler
                sampler = CpuSampler(sink._writer)
                sampler.start()
                self.cpu_sampler = sampler
            except Exception as exc:
                log.warning("cpu sampler disabled (fail-open): %s", exc)
                self.cpu_sampler = None
        except Exception as exc:
            log.warning("log sink disabled (fail-open): %s", exc)
            self.log_sink = None
            if self.forwarder is not None:
                self.forwarder.log_sink = None

    def _close_log_sink(self) -> None:
        sampler, self.cpu_sampler = self.cpu_sampler, None
        if sampler is not None:
            try:
                sampler.stop()
            except Exception:
                pass
        sink, self.log_sink = self.log_sink, None
        if self.forwarder is not None:
            self.forwarder.log_sink = None
        if sink is not None:
            try:
                sink.stop()
            except Exception:
                pass

    # -- DB 싱크 (DATABASE_ENABLED 게이트; 꺼지면 passthrough 전용) ----------
    def _open_db_sink(self, run_id: str, test: int) -> None:
        self._close_db_sink()
        if not db_enabled() or self.forwarder is None:
            return
        try:
            from app.services.receiver2.load_manager import LoadManager
            from app.services.receiver2.record_writer import RecordWriter

            run_dir = Path(self.results_dir) / (run_id or "norun")
            writer = RecordWriter(run_dir)
            writer.start()
            lm = LoadManager(record_writer=writer, run_id=run_id,
                             test=int(test))
            lm.start()
            self.db_sink = _DbSink(lm, writer)
            self.forwarder.db_sink = self.db_sink
            log.info("db sink open (backend=%s, run=%s)",
                     lm.backend_name, run_id)
        except Exception as exc:
            log.warning("db sink disabled (fail-open): %s", exc)
            self.db_sink = None
            if self.forwarder is not None:
                self.forwarder.db_sink = None

    def _close_db_sink(self) -> None:
        sink, self.db_sink = self.db_sink, None
        if self.forwarder is not None:
            self.forwarder.db_sink = None
        if sink is not None:
            try:
                sink.stop()
            except Exception:
                pass

    def _finish_test1_engine(self) -> None:
        """시험1 엔진 종료: 틱 스레드 정지 + 남은 묶음 마감 (기록 전용)."""
        eng = self.test1_engine
        if eng is None:
            return
        if self.forwarder is not None:
            try:
                self.forwarder.detach_engine_worker()
            except Exception:
                pass
        self.test1_engine = None
        if self.forwarder is not None:
            try:
                self.forwarder.test1_engine = None
            except Exception:
                pass
        if self._engine_stop is not None:
            self._engine_stop.set()
        thread = self._engine_thread
        if thread is not None:
            thread.join(timeout=2.0)
        self._engine_stop = None
        self._engine_thread = None
        try:
            import time as _time

            eng.finish(int(_time.time() * 1000))
        except Exception as exc:
            log.warning("test1 engine finish failed (fail-open): %s", exc)

    def _start_test1_engine(self, run_id: str, body: dict | None) -> None:
        """시험1: 표본을 1초 묶음으로 묶고 판정해 bundles/events로 기록한다.

        중계(스풀→sim)는 그대로 두고, 엔진은 기록 전용이다(fail-open).
        """
        t0 = str((body or {}).get("T0") or "")
        if not t0:
            log.warning("test1 engine skipped: start body has no T0")
            return
        tend = str((body or {}).get("TEnd") or "") or None

        def _on_bundle(report):
            sink = self.log_sink
            if sink is not None:
                sink.on_bundle(report)

        def _on_event(event):
            sink = self.log_sink
            if sink is not None:
                sink.on_event(event)

        from app.services.receiver2.engine import Test1Engine

        eng = Test1Engine(run_id, t0, tend,
                          on_bundle=_on_bundle, on_event=_on_event)
        self.test1_engine = eng
        if self.forwarder is not None:
            self.forwarder.test1_engine = eng
            try:
                self.forwarder.attach_engine_worker()
            except Exception:
                pass
        stop = threading.Event()
        self._engine_stop = stop

        def _tick_loop():
            import time as _time

            while not stop.wait(0.25):
                try:
                    eng.tick(int(_time.time() * 1000))
                except Exception:
                    pass

        thread = threading.Thread(target=_tick_loop, daemon=True,
                                  name="test1-engine-tick")
        self._engine_thread = thread
        thread.start()
        log.info("test1 engine open (run=%s)", run_id)

    def close_run(self) -> None:
        """run 종료: 묶음 마감 + DB 싱크 flush/stop + 기록을 nostart로 복귀."""
        self._finish_test1_engine()
        self._close_db_sink()
        if self.forwarder is not None:
            self.forwarder.current_run_id = ""
        self._open_log_sink(None)

    def run_totals(self) -> dict:
        """Spec-shaped per-run Totals (delta since open_run baseline)."""
        base = self._run_baseline or {}
        snap: dict = {}
        try:
            snap = self.forwarder.snapshot_counters() if self.forwarder else {}
        except Exception:
            snap = {}
        proto_base = base.get("received_by_protocol") or {}
        proto_now = snap.get("received_by_protocol") or {}

        def delta(key: str) -> int:
            try:
                return int(snap.get(key, 0) or 0) - int(base.get(key, 0) or 0)
            except Exception:
                return 0

        return {
            "Received": {
                name: int(proto_now.get(name, 0) or 0)
                - int(proto_base.get(name, 0) or 0)
                for name in ("Kafka", "MQTT", "REST")
            },
            "Duplicates": delta("duplicates"),
            "Late": delta("late"),
            "ParseErrors": delta("dlq"),
            "OtherRun": delta("other_run"),
            "SeqOutOfOrder": delta("seq_ooo"),
            "BundleDuplicates": delta("bundle_duplicates"),
            "EventDuplicates": delta("event_duplicates"),
        }

    def collect_evidence(self, run_id: str) -> None:
        """Best-effort: bundle sim evidence into the run folder (async)."""
        def _job() -> None:
            try:
                from app.services.receiver2.collector import collect_run
                collect_run(run_id, Path(self.results_dir))
            except Exception as exc:
                log.warning("evidence collect failed (fail-open): %s", exc)

        try:
            import threading as _th
            _th.Thread(target=_job, daemon=True,
                       name="evidence-collector").start()
        except Exception:
            _job()

    def _maybe_clear_spool_on_run_start(self, run_id: str) -> None:
        """RECEIVER_SPOOL_CLEAR_ON_RUN_START=1 이면 회차 시작 시 스풀을 백업하고 비운다.

        이전 회차의 미전송 잔여물(주로 sim 다운으로 남은 행)이 새 회차의
        수신을 막지 않게 하기 위한 현장용 토글이다. 기본값은 꺼짐(무손실 유지).
        백업에 실패하면 지우지 않고 그대로 진행한다.
        """
        flag = str(os.getenv("RECEIVER_SPOOL_CLEAR_ON_RUN_START", "")
                   or "").strip().lower()
        if flag not in ("1", "true", "yes", "on"):
            return
        spool = self.spool
        if spool is None:
            return
        try:
            total = sum(int(v or 0) for v in spool.counts().values())
        except Exception:
            return
        if total <= 0:
            return
        try:
            import datetime as _dt
            import re as _re

            stamp = _dt.datetime.now().strftime("%Y%m%d-%H%M%S")
            safe_run = _re.sub(r"[^0-9A-Za-z_.-]+", "_", str(run_id or "norun"))
            backup_path = Path(spool.path).with_name(
                f"spool-backup-{safe_run}-{stamp}.db")
            spool.backup_to(backup_path)
        except Exception as exc:
            log.warning("spool backup before clear failed; keeping spool: %s", exc)
            return
        try:
            cleared = spool.clear_all()
            log.info("spool cleared at run start: %d rows (backup: %s)",
                     cleared, backup_path.name)
        except Exception as exc:
            log.warning("spool clear at run start failed (fail-open): %s", exc)

    # -- run 제어에서 호출 -------------------------------------------------
    def open_run(self, run_id: str, test: int, body: dict | None = None) -> Any:
        from app.services.receiver2.broker_lanes import LaneManager

        try:
            if self.lanes is not None:
                self.lanes.stop()
        except Exception:
            pass
        self.lanes = None
        try:
            self._maybe_clear_spool_on_run_start(str(run_id or ""))
        except Exception as exc:
            log.warning("spool clear on run start failed (fail-open): %s", exc)
        self._open_log_sink(run_id)
        self._open_db_sink(run_id, int(test))
        try:
            self.forwarder.current_run_id = str(run_id or "")
            self._run_baseline = self.forwarder.snapshot_counters()
        except Exception:
            self._run_baseline = {}
        try:
            self.lanes = LaneManager(self.forwarder)
            self.lanes.start(int(test))
        except Exception as exc:
            log.warning("lanes start failed: %s", exc)
        if int(test) == 1:
            try:
                self._finish_test1_engine()
                self._start_test1_engine(str(run_id or ""), body)
            except Exception as exc:
                log.warning("test1 engine start failed (fail-open): %s", exc)
        return self.forwarder

    def stop_lanes(self) -> None:
        try:
            if self.lanes is not None:
                self.lanes.stop()
        except Exception:
            pass
        self.lanes = None

    def lanes_readiness(self, timeout_s: float = 30.0) -> dict:
        try:
            if self.lanes is not None:
                return self.lanes.readiness(timeout_s)
        except Exception:
            pass
        return {"kafka": False, "mqtt": False, "rest": True, "ready": False}

    def lanes_stats(self) -> dict:
        try:
            if self.lanes is not None:
                return self.lanes.stats()
        except Exception:
            pass
        return {}

    def latest(self, limit: int = 700, equipment: str = "") -> dict:
        if self.forwarder is None:
            return {"latest": {}}
        return {"latest": self.forwarder.latest_snapshot(
            equipment=equipment, limit=limit)}

    def health(self) -> dict:
        return {"ok": True, "service": "vantiq-receiver"}

    def ready(self) -> tuple:
        return True, {"ready": True, "service": "vantiq-receiver"}

    def stats(self) -> dict:
        totals = self.forwarder.stats() if self.forwarder else {}
        return {"run": self.control.run_id,
                "test": self.lanes.test if self.lanes else None,
                "db_enabled": db_enabled(),
                "db_sink": self.db_sink is not None,
                "totals": totals}


_composition_lock = threading.Lock()


def get_composition() -> ReceiverComposition:
    # Double-checked locking: serve_all threads race here at boot;
    # without it each racing thread keeps its own instance (own
    # spool/forwarder) and ports diverge silently.
    global _composition
    if _composition is None:
        with _composition_lock:
            if _composition is None:
                _composition = ReceiverComposition()
    return _composition


def reset_composition() -> None:
    global _composition
    _composition = None
