"""5번 수신 프로그램 런타임 (2차 시험).

PDF: MES Omniverse PoC 2차 시험 5번 PC 구현 사양서 (JSFLUX) ver.0
- 시험1(1→5): 설비별 1초 묶기 + 판단 (5절). 처리부 단일 순서 (5.6, 부록A)
- 시험2(1→3→5): 판단 없음. ①묶음 해석 + ②이벤트 즉시 전달 (6절)
- 공통: 최신값표 1초 스냅샷 + 이벤트 즉시 (7절), 벌크 적재(8절),
  JSONL 기록(9절), 측정(10절), 시작·종료 알림(11절)

도식(5페이지) 대응:
- 입력큐 1개 + 처리부 스레드 1개: 이 파일 (_loop, 배치 드레인).
- 기록 큐→기록 스레드: record_writer.RecordWriter (처리부 I/O 제거).
- 적재 큐→적재 스레드: load_manager.LoadManager → QuestDB 벌크.
- 최신값표/이벤트: in-memory + GET /latest·/events pull,
  omni_publisher.OmniPublisher가 sim /api/ingest로 push (relay 호환).
- 버리지 않는다: 입력·기록·적재 큐 모두 unbounded, push 표시분만
  cap 초과 시 다음 tick으로 (로깅·기록은 무손실).

판단 참조 구현은 `reference/`에 원본 그대로 둔다
(bucket.py, refjudge.py, messages2.py, catalog2.py).
"""

from __future__ import annotations

import json
import os
import queue
import threading
import time
from collections import defaultdict, deque
from pathlib import Path

from app.services.receiver2.event_log import EventLog
from app.services.receiver2.load_manager import LoadManager
from app.services.receiver2.cpu_sampler import CpuSampler
from app.services.receiver2.omni_publisher import OmniPublisher
from app.services.receiver2.record_writer import RecordWriter


class ReceiverCounters:
    """run.json Totals 누계 (9절). 스레드 안전."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.received = {"Kafka": 0, "MQTT": 0, "REST": 0}
        self.duplicates = 0
        self.late = 0
        self.parse_errors = 0
        self.other_run = 0
        self.seq_out_of_order = 0
        self.bundle_duplicates = 0
        self.event_duplicates = 0
        self.bundles = 0  # 처리 수락한 묶음 수 (로그박스용, 채점 외)
        self.events = 0  # 처리 수락한 이벤트 수 (로그박스용, 채점 외)
        self.dropped_display = 0  # 표시 push에서 밀린 것 (로깅 무관)
        self.max_depth = 0  # 입력큐 최대 깊이 (역압 지표)
        self.started_at = time.monotonic()

    def inc_received(self, protocol: str) -> None:
        with self._lock:
            if protocol in self.received:
                self.received[protocol] += 1
            else:
                self.received["REST"] += 1

    def totals(self) -> dict:
        with self._lock:
            return {
                "Received": dict(self.received),
                "Duplicates": self.duplicates,
                "Late": self.late,
                "ParseErrors": self.parse_errors,
                "OtherRun": self.other_run,
                "SeqOutOfOrder": self.seq_out_of_order,
                "BundleDuplicates": self.bundle_duplicates,
                "EventDuplicates": self.event_duplicates,
            }


def _prim_path(zone: str, unit: str) -> str:
    return f"/World/SemiconductorFab/ProcessZones/{zone}/Equipment/{unit}"


def _rx2_conf() -> dict:
    try:
        root = Path(__file__).resolve().parents[3]
        return json.loads((root / "configs" / "receiver2.json").read_text(
            encoding="utf-8"))
    except Exception:
        return {}


class ReceiverService:
    """입력큐 1개 + 처리부 1개. 수신·적재·기록·화면은 분리 (3절)."""

    _BATCH_DRAIN = 500  # 한 wake에서 처리할 최대 건수 (순서 유지)

    def __init__(
        self,
        results_dir: str | Path,
        run_id: str,
        test: int,
        t0: str | None = None,
        t_end: str | None = None,
        manifest: dict | None = None,
        arrivals_every: int = 100,
    ) -> None:
        self.run_dir = Path(results_dir) / run_id
        self.run_dir.mkdir(parents=True, exist_ok=True)
        self.run_id = run_id
        self.test = test
        self.t0 = t0
        self.t_end = t_end
        self.manifest = dict(manifest or {})
        self.arrivals_every = max(int(arrivals_every or 100), 1)
        self.counters = ReceiverCounters()
        self.input_queue: queue.Queue = queue.Queue()  # 시험2는 묶음①만
        self.event_queue: queue.Queue = queue.Queue()  # 즉시 consume용 미러
        self.latest: dict = {}  # 설비별 {State, Last, 경보} — 처리부가 씀
        self._alarms: dict = {}  # 설비별 진행중 경보 {(원인, 규칙)} — 7절
        self._seq: dict = defaultdict(int)  # 시험2 Seq 역순 검출용
        self._seen_bundles: set = set()  # 시험2 MessageId 중복용
        self._seen_events: set = set()
        self._arrivals_n = 0
        self._sec_buckets: dict = defaultdict(lambda: defaultdict(int))
        self._sec_queue: dict = {}
        self._sec_gap: dict = {}
        self._last_arr_ms: dict = {}  # 설비별 직전 도착 (MaxGapMs용, 9절)
        self._sec_maxgap: dict = defaultdict(dict)  # sec -> {설비: max gap}
        self._last_activity = time.monotonic()  # 종료 5초 drain용 (11.1절)
        self._engine = None
        self._lock = threading.Lock()
        # 10절 묶음당 처리 시간 (최근 2000개 윈도우 + 누적 평균)
        self._lat = deque(maxlen=2000)
        self._lat_n = 0
        self._lat_sum = 0.0
        self._cpu = CpuSampler(record_writer=None)  # start()에서 기록 연결
        # -- 별도 스레드 3종 (처리부 I/O 제거) --
        # 수치는 configs/receiver2.json (코드 수정 없이 변경, 11.2절).
        conf = _rx2_conf()
        self._record = RecordWriter(
            self.run_dir,
            batch_size=int(conf.get("record_batch", 1000) or 1000),
            flush_interval_s=float(conf.get("record_flush_s", 0.2) or 0.2))
        self._record.start()
        self._event_log = EventLog()
        self._load = LoadManager(
            record_writer=self._record, run_id=run_id, test=test,
            bulk_rows=conf.get("db_bulk_rows", 50000),
            interval_s=conf.get("db_bulk_interval_s", 1.0))
        self._load.start()
        self._omni = OmniPublisher(
            snapshot_fn=self.snapshot,
            events_since_fn=None,
            interval_s=1.0)  # relay와 동일: 1초 push 고정. 상세는 poll 응답.
        self._omni.start()
        if self.test == 1 and self.t0:
            self._init_engine()
        self._stop = threading.Event()
        self._worker = threading.Thread(target=self._loop, daemon=True,
                                        name="rx2-process")
        # run.json은 시작 알림 그대로 + 집계는 종료 때 (11.1절)
        if self.manifest:
            self._write_run_json({**self.manifest})

    # -- 시험1 엔진 --
    def _init_engine(self) -> None:
        from app.services.receiver2.engine import Test1Engine

        def _on_bundle(report: dict) -> None:
            # 처리부 스레드: 메모리 갱신 + 큐 위임만 (I/O 금지)
            try:
                from app.services.receiver2.reference.bucket import summarize
                summary = summarize(report, include_runtime=True)
            except Exception:
                summary = dict(report)
            self.counters.bundles += 1
            unit = summary.get("EquipmentId", "")
            with self._lock:
                last_values = summary.get("LastValues", {})
                self.latest[unit] = {
                    "State": summary.get("State", "UNKNOWN"),
                    "Last": dict(last_values),
                    "Zone": report.get("ProcessZone", ""),
                    "EquipmentType": report.get("EquipmentType", ""),
                    "Prim": _prim_path(report.get("ProcessZone", ""), unit),
                }
            self._record.append("bundles.jsonl", summary)
            try:
                from app.services.receiver2.reference.messages2 import (
                    epoch_ms)
                recv = epoch_ms(summary.get("BuiltAt")) if summary.get(
                    "BuiltAt") else 0
                # 10절 시험1 묶음당 처리 시간 = ProcessedAt − BuiltAt
                if recv:
                    import time as _t
                    self._note_latency(_t.time() * 1000.0 - recv)
            except Exception:
                recv = 0
            self._load.submit_report(report, recv)

        def _on_event(event: dict) -> None:
            self.counters.events += 1
            self._apply_alarm(event)
            self._event_log.put(event)
            with self._lock:
                self.event_queue.put(event)
            self._record.append("events.jsonl", event)
            self._load.submit_event(event)

        self._engine = Test1Engine(
            self.run_id, self.t0 or "", self.t_end,
            on_bundle=_on_bundle, on_event=_on_event,
        )

    def _note_latency(self, ms) -> None:
        """10절 묶음당 처리 시간 기록 (음수·비정상 제외)."""
        try:
            ms = float(ms)
        except Exception:
            return
        if not (0 <= ms < 3600000):
            return
        with self._lock:
            self._lat.append(ms)
            self._lat_n += 1
            self._lat_sum += ms

    def latency_stats(self) -> dict:
        """{"n", "avg", "p95", "max"} ms. 시험1=Processed-Built, 시험2=Processed-Received."""
        with self._lock:
            buf = sorted(self._lat)
            n = self._lat_n
            avg = (self._lat_sum / n) if n else 0.0
        if not buf:
            return {"n": n, "avg": round(avg, 1), "p95": 0.0, "max": 0.0}
        p95 = buf[min(len(buf) - 1, int(len(buf) * 0.95))]
        return {"n": n, "avg": round(avg, 1), "p95": round(p95, 1),
                "max": round(buf[-1], 1)}

    def _apply_alarm(self, event: dict) -> None:
        """7절 진행중 경보: RAISED면 넣고 CLEARED면 뺀다."""
        rule = event.get("RuleId") or event.get("EventKind", "")
        cause = event.get("CauseEquipmentId") or event.get("EquipmentId", "")
        state = event.get("State", "")
        key = (cause, rule)
        if state == "RAISED":
            self._alarms[key] = event
            unit = self.latest.setdefault(cause, {"State": "UNKNOWN",
                                                 "Last": {}})
            lst = unit.setdefault("ActiveAlarms", [])
            if key not in [tuple(x) for x in lst]:
                lst.append(list(key))
        elif state == "CLEARED":
            self._alarms.pop(key, None)
            unit = self.latest.get(cause)
            if unit and "ActiveAlarms" in unit:
                unit["ActiveAlarms"] = [x for x in unit["ActiveAlarms"]
                                        if tuple(x) != key]

    # -- 수신부 진입점: 도착시각(단조시계 UTC ms) + run-id를 붙여 큐에 넣는다.
    #    REST는 2xx 먼저 응답 후 호출한다 (3절). 버리지 않는다. --
    def touch_activity(self) -> None:
        try:
            self._last_activity = time.monotonic()
        except Exception:
            pass

    def idle_s(self) -> float:
        try:
            return time.monotonic() - self._last_activity
        except Exception:
            return 0.0

    def submit_bundle(self, item: dict) -> None:
        self.counters.inc_received(str(item.get("Protocol", "REST")))
        self.touch_activity()
        self.input_queue.put(item)  # unbounded: 수신대기로 역압 (3절)
        try:
            depth = self.input_queue.qsize()
            if depth > self.counters.max_depth:
                self.counters.max_depth = depth
        except Exception:
            pass

    def ingest_envelope(self, envelope: dict, protocol: str = "REST",
                        received_at: str | None = None) -> None:
        """signals행 그대로 {Transport,Topic,Key,Headers,Body} 수신 (12.1절)."""
        item = {
            "Protocol": protocol,
            "ReceivedAt": received_at or _utc_now_iso(),
            "Envelope": envelope,
            "Body": envelope.get("Body", {}),
            "Headers": envelope.get("Headers", {}),
        }
        self.submit_bundle(item)

    def ingest_report(self, body: dict, headers: dict | None = None,
                      protocol: str = "REST",
                      received_at: str | None = None) -> None:
        """시험2 묶음 보고서 수신 (6.1절). Body가 fab_report_v1 원형."""
        self.submit_bundle({
            "Protocol": protocol,
            "ReceivedAt": received_at or _utc_now_iso(),
            "Body": body,
            "Headers": dict(headers or {}),
        })

    def submit_event(self, item: dict) -> None:
        # 시험2 이벤트②는 입력큐를 거치지 않고 즉시 이벤트큐로 (6.2절).
        # 같은 EventId 재전송은 처음 것만 반영하고 중복 파일에 둔다.
        self.touch_activity()
        body = item.get("Body", {})
        eid = body.get("EventId")
        if eid is not None:
            if eid in self._seen_events:
                self.counters.event_duplicates += 1
                self._record.append("events_dup.jsonl", {
                    **body, "ReceivedAt": item.get("ReceivedAt")})
                return
            self._seen_events.add(eid)
        self.counters.events += 1
        self._event_log.put(body)
        self.event_queue.put(body)
        self._record.append("events.jsonl",
                            {**body, "ReceivedAt": item.get("ReceivedAt")})
        self._load.submit_event(body)

    def start(self) -> None:
        self._worker.start()
        try:
            self._cpu = CpuSampler(record_writer=self._record)
            self._cpu.start()
        except Exception:
            pass

    def stop(self) -> None:
        self._stop.set()
        self._worker.join(timeout=10)
        try:
            self._cpu.stop()
        except Exception:
            pass
        try:
            self._load.stop()
        except Exception:
            pass
        try:
            self._omni.stop()
        except Exception:
            pass
        try:
            self.counters.dropped_display = self._omni.dropped_msgs
        except Exception:
            pass
        try:
            self._record.close()
        except Exception:
            pass

    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                first = self.input_queue.get(timeout=0.2)
            except queue.Empty:
                self._idle_tick()
                continue
            batch = [first]
            while len(batch) < self._BATCH_DRAIN:
                try:
                    batch.append(self.input_queue.get_nowait())
                except queue.Empty:
                    break
            for item in batch:
                try:
                    if self.test == 1:
                        self._handle_test1(item)
                    else:
                        self._handle_test2_bundle(item)
                except Exception:
                    self.counters.parse_errors += 1
                finally:
                    try:
                        self.input_queue.task_done()
                    except Exception:
                        pass

    def _idle_tick(self) -> None:
        # 5.1-3 유휴 닫힘: 큐가 비었을 때만 수신시계 now로 tick (3절)
        if self.test == 1 and self._engine is not None:
            try:
                from app.services.receiver2.reference.messages2 import epoch_ms
                now = epoch_ms(_utc_now_iso())
                self._engine.tick(now)
            except Exception:
                pass

    # -- 시험1: 묶기+판단. engine経由で Bucket.feed → RefJudge (5절). --
    def _handle_test1(self, item: dict) -> None:
        envelope = item.get("Envelope")
        if envelope is None:
            # 旧 gateway 정규화 경로: Body만 온 경우 Headers를 복원한다 (4.4)
            body = item.get("Body", {})
            headers = dict(item.get("Headers", {}))
            run_id = body.get("RunId") or item.get("RunId") or self.run_id
            if "run-id" not in headers and "X-Run-Id" not in headers:
                headers["run-id"] = run_id
            envelope = {"Headers": headers, "Body": body}
            if "ArrivedAtOffsetMs" in item:
                envelope["ArrivedAtOffsetMs"] = item["ArrivedAtOffsetMs"]
        else:
            body = envelope.get("Body", {})
        # run-id 다르면 세기만 하고 처리·기록·적재하지 않는다 (4.4)
        headers = envelope.get("Headers", {}) or {}
        run_id = headers.get("run-id") or headers.get("X-Run-Id") or body.get(
            "RunId")
        if run_id != self.run_id:
            self.counters.other_run += 1
            return
        # arrivals.jsonl 샘플링 (ArrivalsEvery, 없으면 100)
        self._record_arrival(item, envelope)
        if self._engine is None:
            # T0 없이 열린 run: 묶기·판단 없이 arrivals/counts만 (nostart相当)
            return
        # 도착시각: ReceivedAt 우선, 없으면 원본시각 (12.1절)
        arrival_ms = None
        try:
            from app.services.receiver2.reference.messages2 import epoch_ms
            if item.get("ReceivedAt"):
                arrival_ms = epoch_ms(item["ReceivedAt"])
        except Exception:
            arrival_ms = None
        try:
            res = self._engine.feed_envelope(envelope, arrival_ms)
        except Exception:
            self.counters.parse_errors += 1
            return
        if res == "other-run":
            self.counters.other_run += 1
            return
        # Bucket 내부 duplicates/late를 Totals에 반영 (9절)
        with self.counters._lock:
            self.counters.duplicates = self._engine.duplicates
            self.counters.late = self._engine.late

    def _record_arrival(self, item: dict, envelope: dict) -> None:
        body = envelope.get("Body", {})
        node = body.get("Node") or {}
        self._arrivals_n += 1
        if self._arrivals_n % self.arrivals_every == 1:
            self._record.append("arrivals.jsonl", {
                "MessageId": body.get("MessageId"),
                "EquipmentId": body.get("EquipmentId"),
                "SignalId": node.get("SignalId"),
                "SourceTimestamp": node.get("SourceTimestamp"),
                "ArrivedAt": item.get("ReceivedAt"),
                "Protocol": item.get("Protocol"),
            })
        self._record_counts(str(item.get("Protocol", "REST")),
                            item.get("ReceivedAt"),
                            body.get("EquipmentId"))

    def _record_counts(self, protocol: str, received_at: str | None,
                       equipment) -> None:
        """counts.jsonl 1초 버킷 (9절, 시험1·2 공통).

        MaxGapMs: 그 1초 동안 받은 메시지와 그 설비의 직전 도착 사이
        최대 간격 ms. 1초(1000ms) 넘은 설비만 남긴다.
        """
        try:
            sec = str(received_at or "")[:19]
            b = self._sec_buckets[sec]
            b[protocol] += 1
            self._sec_queue[sec] = self.input_queue.qsize()
            if equipment and received_at:
                from app.services.receiver2.reference.messages2 import (
                    epoch_ms)
                now_ms = epoch_ms(received_at)
                prev = self._last_arr_ms.get(equipment)
                if prev is not None:
                    gap = now_ms - prev
                    if gap > 1000:
                        cur = self._sec_maxgap[sec].get(equipment, 0)
                        if gap > cur:
                            self._sec_maxgap[sec][equipment] = gap
                self._last_arr_ms[equipment] = now_ms
        except Exception:
            pass

    # -- 시험2 ①: 묶음 해석. 판단 없음 (6.1절). --
    def _handle_test2_bundle(self, item: dict) -> None:
        body = item.get("Body", {})
        if body.get("RunId") != self.run_id:
            self.counters.other_run += 1
            return
        mid = body.get("MessageId")
        if mid in self._seen_bundles:
            self.counters.bundle_duplicates += 1
            self._record.append("bundles_dup.jsonl", {
                "MessageId": mid, "RunId": body.get("RunId"),
                "EquipmentId": body.get("EquipmentId"),
                "Seq": body.get("Seq"),
                "PeriodStart": body.get("PeriodStart"),
                "ReceivedAt": item.get("ReceivedAt")})
            return
        self._seen_bundles.add(mid)
        unit, seq = body.get("EquipmentId"), int(body.get("Seq", 0))
        if seq <= self._seq[unit]:
            self.counters.seq_out_of_order += 1  # 저장·기록만, 불합격 아님
        self._seq[unit] = max(self._seq[unit], seq)
        self.counters.bundles += 1
        self._record_counts(str(item.get("Protocol", "REST")),
                            item.get("ReceivedAt"), unit)
        last_values = {s["SignalId"]: [s["Last"]["Value"],
                                       s["Last"]["SourceTimestamp"]]
                       for s in body.get("Signals", [])}
        self.latest[unit] = {"State": body.get("State"), "Last": last_values,
                             "Zone": body.get("ProcessZone", ""),
                             "EquipmentType": body.get("EquipmentType", ""),
                             "Prim": _prim_path(body.get("ProcessZone", ""),
                                                unit or "")}
        self._record.append("bundles.jsonl", {
            "RunId": body.get("RunId"), "EquipmentId": unit, "Seq": seq,
            "PeriodStart": body.get("PeriodStart"),
            "PeriodEnd": body.get("PeriodEnd"),
            "State": body.get("State"),
            "SampleCount": body.get("SampleCount"),
            "LateCount": body.get("LateCount"),
            "ClosedBy": body.get("ClosedBy"),
            "LastValues": last_values, "BuiltAt": body.get("BuiltAt"),
            "ReceivedAt": item.get("ReceivedAt"),
            "ProcessedAt": _utc_now_iso()})
        try:
            from app.services.receiver2.reference.messages2 import epoch_ms
            recv = epoch_ms(item.get("ReceivedAt")) if item.get(
                "ReceivedAt") else 0
            # 10절 시험2 묶음당 처리 시간 = ProcessedAt − ReceivedAt
            if recv:
                import time as _t
                self._note_latency(_t.time() * 1000.0 - recv)
        except Exception:
            recv = 0
        self._load.submit_test2_body(body, recv)

    def snapshot(self, equipment: str | None = None,
                 limit: int = 700) -> dict:
        """Omniverse 앱 1초 스냅샷용 (7절)."""
        with self._lock:
            if equipment:
                one = self.latest.get(equipment)
                return {equipment: one} if one else {}
            items = list(self.latest.items())[:max(int(limit or 700), 1)]
            return {k: v for k, v in items}

    def events_since(self, since: int = 0, limit: int = 200) -> tuple:
        return self._event_log.since(since, limit)

    def drain_events(self, max_items: int = 1000) -> list:
        out = []
        for _ in range(max_items):
            try:
                out.append(self.event_queue.get_nowait())
            except queue.Empty:
                break
        return out

    def finish_test1(self, now_iso: str | None = None) -> None:
        """5.6-9·10 종료 처리: 남은 타이머 + 열린 묶음 end 닫힘."""
        if self.test == 1 and self._engine is not None:
            try:
                from app.services.receiver2.reference.messages2 import epoch_ms
                now = epoch_ms(now_iso) if now_iso else epoch_ms(
                    _utc_now_iso())
                self._engine.finish(now)
            except Exception:
                pass
        self.flush_counts()
        try:
            self._load.flush()
        except Exception:
            pass
        try:
            self._record.flush()
        except Exception:
            pass

    def flush_counts(self) -> None:
        for sec in sorted(self._sec_buckets):
            b = self._sec_buckets[sec]
            self._record.append("counts.jsonl", {
                "Time": sec + "Z" if not sec.endswith("Z") else sec,
                "Received": {k: b.get(k, 0) for k in ("Kafka", "MQTT",
                                                      "REST")},
                "Duplicates": 0, "Late": 0, "ParseErrors": 0, "OtherRun": 0,
                "BundleDuplicates": 0, "EventDuplicates": 0,
                "QueueLength": self._sec_queue.get(sec, 0),
                "MaxGapMs": dict(self._sec_maxgap.get(sec, {})),
            })
        self._sec_buckets.clear()
        self._sec_queue.clear()
        self._sec_maxgap.clear()

    def _write_run_json(self, obj: dict) -> None:
        with open(self.run_dir / "run.json", "w", encoding="utf-8") as f:
            f.write(json.dumps(obj, ensure_ascii=False, indent=2))

    def _write_jsonl(self, name: str, obj: dict) -> None:
        # 구 경로 호환: 기록 스레드로 위임 (동기 쓰기 없음)
        self._record.append(name, obj)


def _utc_now_iso() -> str:
    import datetime
    now = datetime.datetime.now(datetime.timezone.utc)
    return now.strftime("%Y-%m-%dT%H:%M:%S.") + f"{now.microsecond // 1000:03d}Z"


def monotonic_ms() -> int:
    """수신 시계 = 단조시계 기준 UTC ms (3절)."""
    return int(time.monotonic() * 1000)
