"""Durable SQLite spool between receivers and the sim sender.

Contract (the lossless core):
- ``enqueue_and_wait`` returns True only after rows are COMMITTED
  (``synchronous=FULL``): after that point they survive a crash
  until ``ack``ed.
- ``take`` reads in insertion order; ``ack`` deletes exactly those
  rows. Un-acked rows are re-read after reopen (at-least-once; the
  sim dedups by message_id, so re-delivery is safe).
- Capacity is a hard bound: when pending rows reach ``max_rows``
  enqueue waits (backpressure to the caller — Kafka poll, MQTT
  callback, REST handler) instead of growing memory or dropping.

One writer thread owns INSERTs (batched transactions); readers use
a WAL read connection. All public methods are thread-safe.
"""

from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
from collections import deque
from typing import Optional

_KINDS = ("telemetry", "event")


class _Job:
    __slots__ = ("kind", "payloads", "done", "ok")

    def __init__(self, kind, payloads):
        self.kind = kind
        self.payloads = payloads
        self.done = threading.Event()
        self.ok = False


class Spool:
    def __init__(self, path: str, *, max_rows: int = 500_000) -> None:
        self._path = str(path)
        self._max_rows = max(1, int(max_rows))
        self._cond = threading.Condition()
        self._queue: deque = deque()
        self._queued_rows = 0
        self._closed = False
        self._write_conn = self._connect()
        self._write_conn.execute(
            "CREATE TABLE IF NOT EXISTS spool ("
            "id INTEGER PRIMARY KEY AUTOINCREMENT, "
            "kind TEXT NOT NULL, payload TEXT NOT NULL)")
        self._write_conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_spool_kind_id "
            "ON spool(kind, id)")
        self._write_conn.commit()
        with self._cond:
            row = self._write_conn.execute(
                "SELECT COUNT(*) FROM spool").fetchone()
            self._db_rows = int(row[0]) if row else 0
        self._read_conn = self._connect()
        self._read_lock = threading.Lock()
        self._writer = threading.Thread(
            target=self._write_loop, name="spool-writer", daemon=True)
        self._writer.start()

    # -- connections -----------------------------------------------------
    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self._path, check_same_thread=False,
                               timeout=30.0)
        conn.execute("PRAGMA journal_mode=WAL")
        # FULL(기본): 커밋마다 fsync. NORMAL: 프로세스 크래시는 견디지만
        # 전원 단절 시 최근 커밋을 잃을 수 있다. 고속 단계에서 처리량 우선 시 사용.
        sync = str(os.getenv("RECEIVER_SPOOL_SYNC", "FULL") or "FULL").upper()
        if sync not in ("FULL", "NORMAL"):
            sync = "FULL"
        conn.execute(f"PRAGMA synchronous={sync}")
        conn.execute("PRAGMA busy_timeout=30000")
        return conn

    # -- producer side ---------------------------------------------------
    def enqueue_and_wait(self, kind: str, payloads: list,
                         *, timeout_s: Optional[float] = None) -> bool:
        """Durably append payloads; True only once committed.

        Blocks while at capacity (backpressure) until space frees or
        ``timeout_s`` elapses (None = wait until closed or space).
        Returns False on timeout/close without enqueueing anything.
        """
        if kind not in _KINDS:
            raise ValueError(f"spool kind must be one of {_KINDS}: {kind!r}")
        if not payloads:
            return True
        texts = [json.dumps(p, ensure_ascii=False, separators=(",", ":"))
                 for p in payloads]
        job = _Job(kind, texts)
        deadline = None if timeout_s is None else (
            time.monotonic() + max(float(timeout_s), 0.0))
        with self._cond:
            while True:
                if self._closed:
                    return False
                pending = self._db_rows + self._queued_rows
                if pending + len(texts) <= self._max_rows:
                    break
                remaining = (None if deadline is None
                             else deadline - time.monotonic())
                if remaining is not None and remaining <= 0:
                    return False
                self._cond.wait(timeout=remaining)
            self._queue.append(job)
            self._queued_rows += len(texts)
            self._cond.notify_all()
        wait = None
        if deadline is not None:
            wait = max(deadline - time.monotonic(), 0.0)
        if not job.done.wait(timeout=wait):
            return False
        return bool(job.ok)

    def _write_loop(self) -> None:
        conn = self._write_conn
        while True:
            with self._cond:
                while not self._queue and not self._closed:
                    self._cond.wait(timeout=0.2)
                if not self._queue and self._closed:
                    return
                batch = list(self._queue)
                self._queue.clear()
                n = self._queued_rows
                self._queued_rows = 0
            try:
                conn.executemany(
                    "INSERT INTO spool(kind, payload) VALUES (?, ?)",
                    [(j.kind, t) for j in batch for t in j.payloads])
                conn.commit()
                with self._cond:
                    self._db_rows += n
                    self._cond.notify_all()
                for j in batch:
                    j.ok = True
                    j.done.set()
            except Exception:
                try:
                    conn.rollback()
                except Exception:
                    pass
                for j in batch:
                    j.ok = False
                    j.done.set()
                time.sleep(0.05)

    # -- consumer side ---------------------------------------------------
    def take(self, kind: str, limit: int) -> list:
        """Oldest rows first as ``[(rowid, payload_dict), ...]``."""
        with self._read_lock:
            cur = self._read_conn.execute(
                "SELECT id, payload FROM spool WHERE kind=? "
                "ORDER BY id LIMIT ?", (kind, max(int(limit), 1)))
            rows = cur.fetchall()
        out = []
        for row_id, text in rows:
            try:
                out.append((int(row_id), json.loads(text)))
            except Exception:
                continue
        return out

    def ack(self, kind: str, ids: list) -> None:
        """Delete delivered rows; frees capacity for producers."""
        if not ids:
            return
        ids = [int(i) for i in ids]
        with self._read_lock:
            marks = ",".join("?" * len(ids))
            self._read_conn.execute(
                f"DELETE FROM spool WHERE kind=? AND id IN ({marks})",
                (kind, *ids))
            self._read_conn.commit()
        with self._cond:
            self._db_rows = max(self._db_rows - len(ids), 0)
            self._cond.notify_all()

    def counts(self) -> dict:
        with self._read_lock:
            cur = self._read_conn.execute(
                "SELECT kind, COUNT(*) FROM spool GROUP BY kind")
            found = {str(k): int(v) for k, v in cur.fetchall()}
        return {kind: found.get(kind, 0) for kind in _KINDS}

    def pending(self) -> int:
        with self._cond:
            return self._db_rows + self._queued_rows

    @property
    def path(self) -> str:
        return self._path

    def backup_to(self, dest) -> None:
        """스풀 DB 전체를 dest 파일로 온라인 백업한다 (쓰기 스레드와 동시 실행 가능)."""
        dest_conn = sqlite3.connect(str(dest))
        try:
            with self._read_lock:
                self._read_conn.backup(dest_conn)
        finally:
            dest_conn.close()

    def clear_all(self) -> int:
        """스풀의 모든 행과 대기 중인 잡을 버린다. 버린 행 수를 돌려준다.

        대기 중인 잡은 완료되지 않은 것으로 표시해 대기자를 깨운다.
        호출자는 보통 백업(backup_to) 뒤에, 수신 lane이 멈춘 상태에서 부른다.
        """
        with self._cond:
            dropped = list(self._queue)
            self._queue.clear()
            queued_rows = self._queued_rows
            self._queued_rows = 0
            self._write_conn.execute("DELETE FROM spool")
            self._write_conn.commit()
            deleted = self._db_rows
            self._db_rows = 0
            self._cond.notify_all()
        for job in dropped:
            job.ok = False
            job.done.set()
        return int(deleted + queued_rows)

    # -- lifecycle -------------------------------------------------------
    def close(self, timeout: float = 5.0) -> None:
        with self._cond:
            self._closed = True
            self._cond.notify_all()
        try:
            self._writer.join(timeout=max(float(timeout or 0.0), 0.0))
        except Exception:
            pass
        for conn in (self._write_conn, self._read_conn):
            try:
                conn.close()
            except Exception:
                pass


class MemorySpool:
    """인메모리 스풀: 디스크 커밋 없이 큐에만 쌓는다 (속도 우선).

    Spool(SQLite)과 같은 인터페이스(enqueue_and_wait/take/ack/counts/
    pending/backup_to/clear_all/close)를 제공한다. 페이로드는 JSON
    텍스트로 저장한다. 프로세스가 죽으면 대기 행이 사라지므로
    RECEIVER_SPOOL_BACKEND=memory를 켤 때는 무손실 보장을 포기한다.
    한도는 대기 행 수 기준 백프레셔로 동작한다.
    """

    def __init__(self, max_rows: int = 500000, path: str = "",
                 ttl_s: Optional[float] = None) -> None:
        from collections import OrderedDict

        self._rows = {kind: OrderedDict() for kind in _KINDS}
        self._cond = threading.Condition()
        self._max_rows = max(1, int(max_rows or 500000))
        self._next_id = 1
        self._closed = False
        self._path = str(path or "")
        # AUTO_MEMORY_CLEAR=1 이면 오래된 행을 TTL(RECEIVER_SPOOL_MEMORY_TTL_S,
        # 기본 60초) 경과 시 자동 만료시킨다. sim이 동시에 떠 있는 운용에서
        # 메모리에 오래 쌓이지 않게 하는 안전장치이며, 기본값은 꺼짐이다.
        self._ttl_s = self._resolve_ttl(ttl_s)
        self._sweeper = None
        if self._ttl_s is not None:
            self._sweeper = threading.Thread(
                target=self._sweep_loop, name="memory-spool-ttl", daemon=True)
            self._sweeper.start()

    @staticmethod
    def _resolve_ttl(ttl_s: Optional[float]) -> Optional[float]:
        if ttl_s is not None:
            try:
                value = float(ttl_s)
            except (TypeError, ValueError):
                return None
            return value if value > 0 else None
        flag = str(os.getenv("AUTO_MEMORY_CLEAR", "") or "").strip().lower()
        if flag not in ("1", "true", "yes", "on"):
            return None
        try:
            value = float(os.getenv("RECEIVER_SPOOL_MEMORY_TTL_S", "60") or 60)
        except (TypeError, ValueError):
            value = 60.0
        return value if value > 0 else None

    def _sweep_locked(self, now: Optional[float] = None) -> int:
        """TTL을 넘긴 가장 오래된 행부터 제거한다 (cond 락 보유 중 호출)."""
        if self._ttl_s is None:
            return 0
        now = time.monotonic() if now is None else now
        removed = 0
        for rows in self._rows.values():
            while rows:
                first_id = next(iter(rows))
                if now - rows[first_id][1] > self._ttl_s:
                    del rows[first_id]
                    removed += 1
                else:
                    break
        if removed:
            self._cond.notify_all()
        return removed

    def _sweep_loop(self) -> None:
        interval = min(5.0, max(0.2, (self._ttl_s or 60.0) / 4.0))
        while True:
            with self._cond:
                if self._closed:
                    return
                self._cond.wait(timeout=interval)
                if self._closed:
                    return
                self._sweep_locked()

    @property
    def path(self) -> str:
        return self._path

    def _pending_locked(self) -> int:
        return sum(len(rows) for rows in self._rows.values())

    def enqueue_and_wait(self, kind: str, payloads: list,
                         *, timeout_s: Optional[float] = None) -> bool:
        """행들을 큐에 넣고 즉시 True (디스크 커밋 없음). 한도 초과 시 대기한다."""
        if kind not in _KINDS:
            raise ValueError(f"spool kind must be one of {_KINDS}: {kind!r}")
        if not payloads:
            return True
        texts = [json.dumps(p, ensure_ascii=False, separators=(",", ":"))
                 for p in payloads]
        deadline = None if timeout_s is None else (
            time.monotonic() + max(float(timeout_s or 0.0), 0.0))
        enqueued_at = time.monotonic()
        with self._cond:
            while True:
                self._sweep_locked()
                if self._closed:
                    return False
                if self._pending_locked() + len(texts) <= self._max_rows:
                    break
                remaining = (None if deadline is None
                             else deadline - time.monotonic())
                if remaining is not None and remaining <= 0:
                    return False
                self._cond.wait(timeout=remaining)
            rows = self._rows[kind]
            for text in texts:
                rows[self._next_id] = (text, enqueued_at)
                self._next_id += 1
            self._cond.notify_all()
        return True

    def take(self, kind: str, limit: int) -> list:
        """Oldest rows first as [(rowid, payload_dict), ...] (삭제하지 않음)."""
        if kind not in _KINDS:
            return []
        with self._cond:
            self._sweep_locked()
            items = list(self._rows[kind].items())[:max(int(limit or 0), 0)]
        out = []
        for row_id, (text, _ts) in items:
            try:
                out.append((int(row_id), json.loads(text)))
            except Exception:
                continue
        return out

    def ack(self, kind: str, ids: list) -> None:
        """전달 완료된 행을 삭제한다 (용량 해제)."""
        if kind not in _KINDS or not ids:
            return
        with self._cond:
            rows = self._rows[kind]
            for i in ids:
                rows.pop(int(i), None)
            self._cond.notify_all()

    def counts(self) -> dict:
        with self._cond:
            self._sweep_locked()
            return {kind: len(self._rows[kind]) for kind in _KINDS}

    def pending(self) -> int:
        with self._cond:
            self._sweep_locked()
            return self._pending_locked()

    def backup_to(self, dest) -> None:
        """대기 행들을 JSONL로 백업한다 ({"kind","id","payload"} 한 줄씩).

        페이로드는 이미 JSON 텍스트로 저장돼 있으므로 파싱 없이 그대로 쓴다
        (수백만 행 백업이 시작 타임아웃 안에 끝나야 한다).
        """
        with self._cond:
            self._sweep_locked()
            snapshot = [(kind, rid, text)
                        for kind in _KINDS
                        for rid, (text, _ts) in self._rows[kind].items()]
        with open(dest, "w", encoding="utf-8", buffering=1024 * 1024) as fh:
            write = fh.write
            for kind, rid, text in snapshot:
                write('{"kind": "%s", "id": %d, "payload": %s}\n'
                      % (kind, rid, text))

    def clear_all(self) -> int:
        with self._cond:
            cleared = self._pending_locked()
            for rows in self._rows.values():
                rows.clear()
            self._cond.notify_all()
        return int(cleared)

    def close(self, timeout: float = 5.0) -> None:
        with self._cond:
            self._closed = True
            self._cond.notify_all()
        if self._sweeper is not None:
            self._sweeper.join(timeout=max(float(timeout or 0.0), 0.0))
            self._sweeper = None
