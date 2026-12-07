"""이벤트 로그 (도식의 이벤트 큐 + Omniverse 즉시 전달의 pull 평면).

- put()은 처리부 스레드에서 호출, 절대 막지 않음 (deque append).
- Kit 확장(새로 만들 것)은 GET /events?since=<seq> 로 폴링한다.
- in-memory event_queue(기존)도 유지한다 — backward compat.
"""
from __future__ import annotations

import threading
from collections import deque


class EventLog:
    def __init__(self, maxlen: int = 20000) -> None:
        self._lock = threading.Lock()
        self._buf: deque = deque(maxlen=maxlen)
        self._seq = 0

    def put(self, event: dict) -> int:
        with self._lock:
            self._seq += 1
            item = dict(event)
            item["_seq"] = self._seq
            self._buf.append(item)
            return self._seq

    def since(self, since_seq: int = 0, limit: int = 200) -> tuple:
        """since_seq보다 새 항목 limit개 + 현재 최신 seq."""
        limit = max(1, min(int(limit or 200), 1000))
        with self._lock:
            items = [e for e in self._buf if e.get("_seq", 0) > since_seq]
            latest = self._seq
        return items[:limit], latest

    def latest_seq(self) -> int:
        with self._lock:
            return self._seq
