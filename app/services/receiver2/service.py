"""5번 수신 프로그램 런타임 (2차 시험).

PDF: MES Omniverse PoC 2차 시험 5번 PC 구현 사양서 (JSFLUX) ver.0
- 시험1(1→5): 설비별 1초 묶기 + 판단 (5절). 처리부 단일 순서 (5.6, 부록A)
- 시험2(1→3→5): 판단 없음. ①묶음 해석 + ②이벤트 즉시 전달 (6절)
- 공통: 최신값표 1초 스냅샷 + 이벤트 즉시 (7절), 벌크 적재(8절),
  JSONL 기록(9절), 측정(10절), 시작·종료 알림(11절)

판단 참조 구현은 `reference/`에 원본 그대로 둔다
(bucket.py, refjudge.py, messages2.py, catalog2.py).
런타임은 참조에 직접 의존하지 않고, 채점 게이트는
`judge2.py compare` (12.1절) 이다.
"""

from __future__ import annotations

import json
import queue
import threading
import time
from collections import defaultdict
from pathlib import Path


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


class ReceiverService:
    """입력큐 1개 + 처리부 1개. 수신·적재·기록·화면은 분리 (3절)."""

    def __init__(self, results_dir: str | Path, run_id: str, test: int) -> None:
        self.run_dir = Path(results_dir) / run_id
        self.run_dir.mkdir(parents=True, exist_ok=True)
        self.run_id = run_id
        self.test = test
        self.counters = ReceiverCounters()
        self.input_queue: queue.Queue = queue.Queue()  # 시험2는 묶음①만
        self.event_queue: queue.Queue = queue.Queue()  # 시험2 이벤트②는 직접
        self.latest: dict = {}  # 설비별 {State, Last, 경보} — 처리부가 씀, 앱이 1초마다 읽음
        self._seq: dict = defaultdict(int)  # 시험2 Seq 역순 검출용
        self._seen_bundles: set = set()  # 시험2 MessageId 중복용
        self._seen_events: set = set()
        self._stop = threading.Event()
        self._worker = threading.Thread(target=self._loop, daemon=True)

    def start(self) -> None:
        self._worker.start()

    def stop(self) -> None:
        self._stop.set()
        self._worker.join(timeout=5)

    # -- 수신부 진입점: 도착시각(단조시계 UTC ms) + run-id를 붙여 큐에 넣는다.
    #    REST는 2xx 먼저 응답 후 호출한다 (3절). 버리지 않는다. --
    def submit_bundle(self, item: dict) -> None:
        self.counters.inc_received(str(item.get("Protocol", "REST")))
        self.input_queue.put(item)

    def submit_event(self, item: dict) -> None:
        # 시험2 이벤트②는 입력큐를 거치지 않고 즉시 이벤트큐로 (6.2절).
        # 같은 EventId 재전송은 처음 것만 반영하고 중복 파일에 둔다.
        body = item.get("Body", {})
        eid = body.get("EventId")
        if eid is not None:
            if eid in self._seen_events:
                self.counters.event_duplicates += 1
                self._write_jsonl("events_dup.jsonl", {
                    **body, "ReceivedAt": item.get("ReceivedAt")})
                return
            self._seen_events.add(eid)
        self.counters.events += 1
        self.event_queue.put(item)
        self._write_jsonl("events.jsonl", {**body,
                                           "ReceivedAt": item.get("ReceivedAt")})

    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                item = self.input_queue.get(timeout=0.2)
            except queue.Empty:
                continue
            try:
                if self.test == 1:
                    self._handle_test1(item)
                else:
                    self._handle_test2_bundle(item)
            except Exception:
                self.counters.parse_errors += 1

    # -- 시험1: 묶기+판단. 상세는 reference/bucket.py·refjudge.py (5절). --
    def _handle_test1(self, item: dict) -> None:
        body = item.get("Body", {})
        run_id = body.get("RunId", item.get("RunId", self.run_id))
        if run_id != self.run_id:
            self.counters.other_run += 1
            return
        # TODO(판단 연동): arrival 순서로 Bucket.feed → 닫힌 묶음 summarize →
        # RefJudge.bundle/tick/immediate → events.jsonl·bundles.jsonl 기록,
        # 최신값표 갱신, 적재큐 전달. 채점 게이트: judge2 compare 종료코드 0.
        # 최신값표는 판단과 무관하게 매 신호 갱신한다 (7절).
        unit = body.get("EquipmentId")
        node = body.get("Node") or {}
        if unit:
            entry = self.latest.setdefault(unit, {"State": "UNKNOWN", "Last": {}})
            if node.get("SignalId") == "equipment_state":
                entry["State"] = node.get("Value", entry["State"])
            elif node.get("SignalId"):
                entry["Last"][node["SignalId"]] = [node.get("Value"),
                                                   node.get("SourceTimestamp")]
        self._write_jsonl("arrivals.jsonl", {
            "MessageId": body.get("MessageId"),
            "EquipmentId": body.get("EquipmentId"),
            "SignalId": (body.get("Node") or {}).get("SignalId"),
            "SourceTimestamp": (body.get("Node") or {}).get("SourceTimestamp"),
            "ArrivedAt": item.get("ReceivedAt"),
            "Protocol": item.get("Protocol"),
        })

    # -- 시험2 ①: 묶음 해석. 판단 없음 (6.1절). --
    def _handle_test2_bundle(self, item: dict) -> None:
        body = item.get("Body", {})
        if body.get("RunId") != self.run_id:
            self.counters.other_run += 1
            return
        mid = body.get("MessageId")
        if mid in self._seen_bundles:
            self.counters.bundle_duplicates += 1
            self._write_jsonl("bundles_dup.jsonl", {
                "MessageId": mid, "RunId": body.get("RunId"),
                "EquipmentId": body.get("EquipmentId"), "Seq": body.get("Seq"),
                "PeriodStart": body.get("PeriodStart"),
                "ReceivedAt": item.get("ReceivedAt")})
            return
        self._seen_bundles.add(mid)
        unit, seq = body.get("EquipmentId"), int(body.get("Seq", 0))
        if seq <= self._seq[unit]:
            self.counters.seq_out_of_order += 1  # 저장·기록만, 불합격 아님 (9.2절)
        self._seq[unit] = max(self._seq[unit], seq)
        self.counters.bundles += 1
        last_values = {s["SignalId"]: [s["Last"]["Value"], s["Last"]["SourceTimestamp"]]
                       for s in body.get("Signals", [])}
        self.latest[unit] = {"State": body.get("State"), "Last": last_values}
        # TODO(적재): Samples 전부 + Late 목록을 DB 벌크 큐로 (8절)
        self._write_jsonl("bundles.jsonl", {
            "RunId": body.get("RunId"), "EquipmentId": unit, "Seq": seq,
            "PeriodStart": body.get("PeriodStart"), "PeriodEnd": body.get("PeriodEnd"),
            "State": body.get("State"), "SampleCount": body.get("SampleCount"),
            "LateCount": body.get("LateCount"), "ClosedBy": body.get("ClosedBy"),
            "LastValues": last_values, "BuiltAt": body.get("BuiltAt"),
            "ReceivedAt": item.get("ReceivedAt"),
            "ProcessedAt": _utc_now_iso()})

    def snapshot(self) -> dict:
        """Omniverse 앱 1초 스냅샷용 (7절)."""
        return dict(self.latest)

    def drain_events(self, max_items: int = 1000) -> list:
        out = []
        for _ in range(max_items):
            try:
                out.append(self.event_queue.get_nowait())
            except queue.Empty:
                break
        return out

    def _write_jsonl(self, name: str, obj: dict) -> None:
        with open(self.run_dir / name, "a", encoding="utf-8") as f:
            f.write(json.dumps(obj, ensure_ascii=False) + "\n")


def _utc_now_iso() -> str:
    import datetime
    now = datetime.datetime.now(datetime.timezone.utc)
    return now.strftime("%Y-%m-%dT%H:%M:%S.") + f"{now.microsecond // 1000:03d}Z"


def monotonic_ms() -> int:
    """수신 시계 = 단조시계 기준 UTC ms (3절)."""
    return int(time.monotonic() * 1000)
