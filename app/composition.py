"""5번 수신 프로그램 composition root (2차 시험).

구 relay의 합성 데이터 생성·product 전송 펌프를 제거하고,
수신 경로(gateway_ingest Kafka/MQTT/REST: 시험1은 1번, 시험2는 3번 브로커로 절체)와
receiver2 서비스(시험1 묶기·판단 / 시험2 ①② 해석) + 영속 계층
(postgres/cassandra 중 DATABASE 선택)만 엮는다.

- .env는 경로·비밀·포트만, 수치는 configs/receiver2.json (config-driven 유지)
- 서비스 객체가 비즈니스 로직을 구현한다 (composition은 배선만)
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
from pathlib import Path
from typing import Any, Optional

log = logging.getLogger("receiver.composition")

# relay의 logging.summary_interval_s와 같은 역할. 5초마다 요약 박스 1줄.
SUMMARY_INTERVAL_S = 5.0

_composition: Optional["ReceiverComposition"] = None


class ReceiverComposition:
    def __init__(self, results_dir: str = "./results") -> None:
        from app.services.receiver2.control import RunControl

        self.control = RunControl(results_dir=results_dir)
        self.receiver = None  # run start 시 (run_id, test)로 생성
        self.gateway_ingress = None
        self.vantiq_ingress = None
        self.lanes = None  # LaneManager (시험별 broker lane, broker_lanes)
        self._started = False

    async def startup(self) -> None:
        if self._started:
            return  # 3포트 serve_all에서 lifespan이 3번 돌므로 1회만
        self._started = True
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
        # 수신 lane을 연다. Kafka/MQTT 어댑터는 broker가 있을 때 붙는다.
        # REST는 마운트된 gateway 라우터로 즉시 받는다 (즉시 2xx).
        import time as _time

        from app.services.gateway_ingest.ingress_service import (
            GatewayIngressService,
        )

        ingress = GatewayIngressService(
            publish=self._forward_point,
            epoch_base=int(_time.time() * 1000),
        )
        await ingress.start()
        self.gateway_ingress = ingress
        self._summary_task = asyncio.create_task(self._summary_loop())
        log.info("receiver startup: ingest lane open")

    def _forward_point(self, point: Any) -> None:
        """gateway 정규화 포인트 → 수신 입력큐 (opcua_json Body 재구성).

        4.4절: run-id/Header 유실 금지. point가 run-id를 들고 있으면
        그대로 Headers에 넣어 OtherRun 구분이 되게 한다.
        온라인 정규화 경로의フォールバックであり、原形fast-pathは
        main._gateway_submit が先に処理する.
        """
        if self.receiver is None:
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
        elif self.receiver is not None:
            headers["run-id"] = self.receiver.run_id
        self.receiver.submit_bundle({
            "Protocol": protocol,
            "ReceivedAt": iso,
            "Headers": headers,
            "Body": {
                "MessageId": str(getattr(point, "message_id", "")
                                 or f"{equipment_id}:{signal_id}:{ts}"),
                "EquipmentId": equipment_id,
                "EquipmentType": str(getattr(point, "equipment_type", "") or ""),
                "ProcessZone": str(getattr(point, "process_zone", "") or ""),
                "RunId": headers.get("run-id", getattr(self.receiver, "run_id", "")),
                "Node": {
                    "SignalId": signal_id,
                    "Value": value,
                    "SourceTimestamp": iso,
                    "EngineeringUnits": str(getattr(point, "unit", "") or ""),
                    "DataType": dtype,
                },
            },
        })

    async def shutdown(self) -> None:
        task = getattr(self, "_summary_task", None)
        if task is not None:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        if self.receiver is not None:
            self.receiver.stop()

    async def _summary_loop(self) -> None:
        while True:
            try:
                await asyncio.sleep(SUMMARY_INTERVAL_S)
            except asyncio.CancelledError:
                break
            try:
                self._log_summary()
            except Exception as exc:
                log.warning("summary failed: %s", exc)

    def _log_summary(self) -> None:
        """relay summary 박스와 같은 역할. 5초마다 1박스 (터미널 가시성).

        in(수신) · save/load(DB 적재) · sent(sim 전송) · drop을 한눈에.
        프로토콜별(kafka/mqtt/rest) 카운터도 lane 행에 표시한다.
        """
        import time as _time

        from app.services.receiver2.db_backends import selected_backend
        try:
            db = selected_backend()
        except Exception:
            db = os.getenv("DATABASE", "questdb") or "questdb"
        bar = "+" + "-" * 66 + "+"
        if self.receiver is None:
            log.info("\n%s\n| %-64s |\n| %-64s |\n%s\n"
                     "| %-64s |\n%s",
                     bar, "receiver summary [idle]",
                     "SRC:wait -> MK:- -> DB:%s -> OUT:omniverse" % db,
                     bar, "kafka - | mqtt - | rest -   "
                     "waiting for run start (POST /run/start)", bar)
            return
        r = self.receiver
        c = r.counters
        elapsed = max(_time.monotonic() - c.started_at, 1.0)
        try:
            recv = dict(c.received)
        except Exception:
            recv = {}
        total_in = sum(recv.values())
        drop = (c.duplicates + c.parse_errors + c.other_run
                + c.bundle_duplicates + c.event_duplicates)
        try:
            depth = (r.input_queue.qsize() + r._load.depth()
                     + r._record.depth())
        except Exception:
            depth = r.input_queue.qsize()
        try:
            last_db = dict(getattr(r._load, "last_rec", {}) or {})
            rows = dict(last_db.get("Rows", {}) or {})
            db_ms = last_db.get("Ms", 0)
            db_note = (" skipped(%s)" % last_db.get("skipped")
                       if last_db.get("skipped") else "")
        except Exception:
            rows, db_ms, db_note = {}, 0, ""
        try:
            omni = r._omni
            sent = (getattr(omni, "pushed_msgs", 0),
                    getattr(omni, "pushed_batches", 0),
                    getattr(omni, "push_errors", 0))
            push_on = "on" if getattr(omni, "enabled", False) else "off"
        except Exception:
            sent, push_on = (0, 0, 0), "?"
        try:
            lane_err = sum(
                (v.get("errors", 0) if isinstance(v, dict) else 0)
                for v in (self.lanes_stats() or {}).values())
        except Exception:
            lane_err = 0
        src = "pc1" if r.test == 1 else "edge3"
        mk = "bucket+judge" if r.test == 1 else "parse"
        line1 = "receiver summary [test=%d run=%s]" % (r.test, r.run_id)
        line2 = "SRC:%s -> MK:%s -> DB:%s -> OUT:omniverse(push %s)" % (
            src, mk, db, push_on)
        line3 = "kafka +%d | mqtt +%d | rest +%d | lane-err %d" % (
            recv.get("Kafka", 0), recv.get("MQTT", 0),
            recv.get("REST", 0), lane_err)
        line4 = ("in +%d (%d) | bundle +%d | event +%d | drop +%d | "
                 "depth %d | tps %.1f" % (
                     total_in, total_in, c.bundles, c.events,
                     drop, depth, total_in / elapsed))
        line5 = ("save+load +%d rows (s:%d/b:%d/e:%d %.0fms%s) | "
                 "sent +%d (%d batches, err %d)" % (
                     sum(rows.values()), rows.get("samples", 0),
                     rows.get("bundles", 0), rows.get("events", 0),
                     db_ms or 0, db_note, sent[0], sent[1], sent[2]))
        line6 = ("dup %d | late %d | parse %d | other-run %d | "
                 "seq-ooo %d | b-dup %d | e-dup %d" % (
                     c.duplicates, c.late, c.parse_errors, c.other_run,
                     c.seq_out_of_order, c.bundle_duplicates,
                     c.event_duplicates))
        # 10절 측정지표 행: 묶음당 처리 시간 + CPU (전체 코어 대비 %)
        try:
            lat = r.latency_stats()
        except Exception:
            lat = {"n": 0, "avg": 0.0, "p95": 0.0, "max": 0.0}
        try:
            cpu = dict(getattr(getattr(r, "_cpu", None), "last", {}) or {})
        except Exception:
            cpu = {}
        line7 = ("proc lat avg %.1fms p95 %.1fms (n=%d) | "
                 "cpu %s%% mem %sMB" % (
                     lat.get("avg", 0.0), lat.get("p95", 0.0),
                     lat.get("n", 0),
                     cpu.get("cpu", "-"), cpu.get("mem", "-")))
        log.info("\n%s\n| %-64s |\n| %-64s |\n%s\n| %-64s |\n"
                 "| %-64s |\n| %-64s |\n| %-64s |\n| %-64s |\n%s",
                 bar, line1, line2, bar, line3, line4, line5, line6,
                 line7, bar)

    # -- run 제어에서 호출 --
    def open_run(self, run_id: str, test: int, body: dict | None = None) -> Any:
        from app.services.receiver2.broker_lanes import LaneManager
        from app.services.receiver2.service import ReceiverService

        # 이전 lane 정지 후 시험별 lane 기동 (끝-offset 재할당, 4.1절)
        try:
            if self.lanes is not None:
                self.lanes.stop()
        except Exception:
            pass
        self.lanes = None
        if self.receiver is not None:
            try:
                self.receiver.stop()
            except Exception:
                pass
        results = "./results"
        body = dict(body or {})
        self.receiver = ReceiverService(
            results, run_id, test,
            t0=body.get("T0"), t_end=body.get("TEnd"),
            manifest=body,
            arrivals_every=int(body.get("ArrivalsEvery", 100) or 100),
        )
        self.receiver.start()
        try:
            self.lanes = LaneManager(self.receiver)
            self.lanes.start(int(test))
        except Exception as exc:
            log.warning("lanes start failed: %s", exc)
        return self.receiver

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
        if self.receiver is None:
            return {"latest": {}}
        try:
            snap = self.receiver.snapshot(equipment=equipment or None,
                                          limit=limit)
        except TypeError:
            snap = self.receiver.snapshot()
            items = list(snap.items())[:limit]
            snap = dict(items)
            if equipment:
                snap = {equipment: snap[equipment]} if equipment in snap else {}
        return {"latest": snap}

    def health(self) -> dict:
        return {"ok": True, "service": "vantiq-receiver"}

    def ready(self) -> tuple:
        return True, {"ready": True, "service": "vantiq-receiver"}

    def stats(self) -> dict:
        if self.receiver is None:
            return {"run": None, "totals": {}}
        return {"run": self.receiver.run_id,
                "test": self.receiver.test,
                "totals": self.receiver.counters.totals()}


def get_composition() -> ReceiverComposition:
    global _composition
    if _composition is None:
        _composition = ReceiverComposition()
    return _composition


def reset_composition() -> None:
    global _composition
    _composition = None
