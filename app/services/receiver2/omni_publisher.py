"""Omniverse 전송 스레드 (사양서 7절).

판단 요약 (이전 relay가 telemetry를 sim /api/ingest :3000에 직접 POST
하던 경로)과 pull 평면(GET /latest + GET /events)을 병행한다.

- push (relay 호환): 1초마다 바뀐 설비의 Last를 ingest envelope
  (schema_version 1.0, messages ≤500)으로 POST. Kit에서 특정 설비
  선택 시 상세 실시간 폴링이 그대로 동작한다.
- pull (2차 정석): Kit 신규모듈이 receiver GET /latest(스냅샷),
  GET /events(즉시 이벤트)를 직접 읽는다.
- 전송 스레드만 HTTP를 쏜다. 처리부·판단은 절대 막지 않는다
  (실패·지연은 카운터에만, fail-open).
- OMNIVERSE_PUSH_ENABLED=0이면 push를 끄고 pull만 둔다.
"""
from __future__ import annotations

import os
import threading
import time
import urllib.request
import uuid

try:
    import orjson as _orjson

    def _dumps(obj) -> bytes:
        return _orjson.dumps(obj)
except Exception:  # pragma: no cover
    import json as _json

    def _dumps(obj) -> bytes:
        return _json.dumps(obj, ensure_ascii=False).encode("utf-8")


def _utc_now_iso() -> str:
    import datetime
    now = datetime.datetime.now(datetime.timezone.utc)
    return now.strftime("%Y-%m-%dT%H:%M:%S.") + f"{now.microsecond // 1000:03d}Z"


class OmniPublisher:
    def __init__(self, snapshot_fn=None, events_since_fn=None,
                 ingest_url: str = "", events_url: str = "",
                 token: str = "", enabled: bool | None = None,
                 interval_s: float = 1.0, batch: int = 500,
                 max_msgs_per_tick: int = 4000) -> None:
        ingest_url = (ingest_url
                      or os.getenv("PRODUCT_INGEST_URL", "")
                      or os.getenv("OMNIVERSE_INGEST_URL", "")
                      or "http://127.0.0.1:3000/api/ingest")
        if enabled is None:
            enabled = os.getenv("OMNIVERSE_PUSH_ENABLED", "1") not in (
                "0", "false", "no")
        self.enabled = bool(enabled)
        self.ingest_url = ingest_url
        # 이벤트 push는 끔 (fab 이벤트 스키마 ≠ Kit /api/events 스키마).
        # 이벤트는 GET /events pull이 정석. 필요하면 아래를 켠다.
        self.events_url = events_url or os.getenv("PRODUCT_EVENTS_URL", "")
        self.push_events = os.getenv("OMNIVERSE_PUSH_EVENTS", "0") not in (
            "0", "false", "no") and bool(self.events_url)
        self.token = token or os.getenv("ISAACSIM_API_TOKEN", "") or os.getenv(
            "VANTIQ_INGEST_TOKEN", "")
        self._snapshot_fn = snapshot_fn
        self._events_since_fn = events_since_fn
        self._interval = max(float(interval_s or 1.0), 0.2)
        self._batch = max(int(batch or 500), 1)
        self._cap = max(int(max_msgs_per_tick or 4000), 500)
        self._last_sent: dict = {}  # unit -> {SignalId: Value}
        self._seq: dict = {}  # unit -> sequence
        self._event_seq = 0
        self.pushed_msgs = 0
        self.pushed_batches = 0
        self.push_errors = 0
        self.dropped_msgs = 0  # 표시용이라 오래된 변경은 버림 (로깅은 무손실)
        self._stop = threading.Event()
        self._worker = threading.Thread(target=self._loop, daemon=True,
                                        name="omni-publisher")

    def start(self) -> None:
        self._worker.start()

    def stop(self) -> None:
        self._stop.set()
        self._worker.join(timeout=5)

    # -- 내부 --
    def _headers(self) -> dict:
        h = {"Content-Type": "application/json"}
        if self.token:
            h["Authorization"] = f"Bearer {self.token}"
        return h

    def _post(self, url: str, obj: dict, timeout: float = 4.0) -> bool:
        try:
            req = urllib.request.Request(url, data=_dumps(obj),
                                         headers=self._headers())
            with urllib.request.urlopen(req, timeout=timeout) as res:
                res.read()
            return True
        except Exception:
            self.push_errors += 1
            return False

    def _loop(self) -> None:
        while not self._stop.is_set():
            t0 = time.monotonic()
            try:
                if self.enabled:
                    self._tick()
            except Exception:
                self.push_errors += 1
            dt = time.monotonic() - t0
            self._stop.wait(max(self._interval - dt, 0.05))

    def _tick(self) -> None:
        if self._snapshot_fn is None:
            return
        try:
            snap = self._snapshot_fn() or {}
        except Exception:
            return
        msgs: list = []
        for unit, info in snap.items():
            last = info.get("Last") or {}
            prev = self._last_sent.get(unit)
            if prev == last:
                continue  # 안 바뀐 설비는 안 보냄
            self._last_sent[unit] = dict(last)
            etype = info.get("EquipmentType") or info.get("Type") or ""
            zone = info.get("Zone", "")
            seq = self._seq.get(unit, 0)
            for sid, lv in last.items():
                if isinstance(lv, (list, tuple)) and len(lv) >= 1:
                    val, ts = lv[0], (lv[1] if len(lv) > 1 else "")
                else:  # 시험2 구형 {sid: val} 호환
                    val, ts = lv, ""
                seq += 1
                msgs.append({
                    "message_id": f"{unit}:{sid}:{seq}",
                    "equipment_id": unit,
                    "equipment_type": etype or zone or "unknown",
                    "signal_id": str(sid),
                    "value": val,
                    "unit": "",
                    "quality": "GOOD",
                    "event_time": ts or _utc_now_iso(),
                    "sequence": seq,
                    "source": "RECEIVER2",
                })
                if len(msgs) >= self._cap:
                    break
            self._seq[unit] = seq
            if len(msgs) >= self._cap:
                break
        # cap 초과분은 다음 tick에 (표시용 drop으로 계수)
        if len(msgs) >= self._cap:
            self.dropped_msgs += 0  # 이번 tick분은 전부 보냄, 나머지는 다음에
        for i in range(0, len(msgs), self._batch):
            chunk = msgs[i:i + self._batch]
            env = {"schema_version": "1.0",
                   "batch_id": f"rx2-{uuid.uuid4().hex[:12]}",
                   "sent_at": _utc_now_iso(), "messages": chunk}
            if self._post(self.ingest_url, env):
                self.pushed_msgs += len(chunk)
                self.pushed_batches += 1
