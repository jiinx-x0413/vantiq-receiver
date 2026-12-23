"""기록 스레드 (사양서 9절, 도식의 기록 큐 → 기록 스레드).

처리부 스레드에서 파일 I/O를 치우기 위한 단일 라이터 스레드.
- append()는 절대 막지 않는다 (unbounded queue, 기록은 버리지 않음).
- 0.2초마다 또는 1000건마다 배치로 flush한다.
- 파일 핸들은 열어 두고 재사용한다 (매 묶음 open/append 제거).
"""
from __future__ import annotations

import queue
import threading

try:  # 빠른 경로 (있을 때만, 없어도 동작)
    import orjson as _orjson
except Exception:  # pragma: no cover
    _orjson = None


def _dump(obj: dict) -> str:
    if _orjson is not None:
        return _orjson.dumps(obj).decode("utf-8")
    import json as _json
    return _json.dumps(obj, ensure_ascii=False)


class RecordWriter:
    """RESULTS_DIR2/<RunId>/ JSONL 비동기 기록기."""

    def __init__(self, run_dir, batch_size: int = 1000,
                 flush_interval_s: float = 0.2) -> None:
        from pathlib import Path
        self.run_dir = Path(run_dir)
        self.run_dir.mkdir(parents=True, exist_ok=True)
        self._q: queue.Queue = queue.Queue()  # (name, line) — 버리지 않음
        self._batch = max(int(batch_size or 1000), 1)
        self._interval = max(float(flush_interval_s or 0.2), 0.05)
        self._handles: dict = {}
        self._pending = 0
        self.queued = 0
        self.written = 0
        self._stop = threading.Event()
        self._worker = threading.Thread(target=self._loop, daemon=True,
                                        name="record-writer")

    def start(self) -> None:
        self._worker.start()

    def append(self, name: str, obj: dict) -> None:
        """막지 않음. 처리부·적재·전송 스레드 어디서든 호출 가능."""
        self._q.put((name, _dump(obj)))
        self.queued += 1

    def touch(self, name: str) -> None:
        """기록이 없어도 파일이 존재해야 하는 산출물을 빈 파일로 만든다."""
        with open(self.run_dir / name, "a", encoding="utf-8"):
            pass

    def _handle(self, name: str):
        h = self._handles.get(name)
        if h is None:
            h = open(self.run_dir / name, "a", encoding="utf-8")
            self._handles[name] = h
        return h

    def _loop(self) -> None:
        while not self._stop.is_set() or not self._q.empty():
            try:
                name, line = self._q.get(timeout=self._interval)
            except queue.Empty:
                self._flush_handles()
                continue
            try:
                self._handle(name).write(line + "\n")
                self.written += 1
                self._pending += 1
            finally:
                self._q.task_done()
            # 배치로 묶어 토로 — 큐에 더 있으면 계속 쓰고 임계에서 flush
            drained = 1
            while drained < self._batch:
                try:
                    name, line = self._q.get_nowait()
                except queue.Empty:
                    break
                try:
                    self._handle(name).write(line + "\n")
                    self.written += 1
                    self._pending += 1
                finally:
                    self._q.task_done()
                drained += 1
            if self._pending >= self._batch:
                self._flush_handles()

    def _flush_handles(self) -> None:
        if not self._pending:
            return
        for h in self._handles.values():
            try:
                h.flush()
            except Exception:
                pass
        self._pending = 0

    def flush(self, timeout: float = 10.0) -> None:
        """큐가 빌 때까지 대기 (종료 처리용)."""
        self._q.join()
        self._flush_handles()

    def close(self) -> None:
        self.flush()
        self._stop.set()
        self._worker.join(timeout=5)
        self._flush_handles()
        for h in self._handles.values():
            try:
                h.close()
            except Exception:
                pass
        self._handles.clear()

    def depth(self) -> int:
        return self._q.qsize()
