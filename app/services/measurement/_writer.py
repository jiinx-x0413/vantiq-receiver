"""Background JSONL writer: bounded queue, batch write, drop counting."""

from __future__ import annotations

import json
import queue
import threading
import time


class AsyncJsonlWriter:
    """One writer thread per process. Never blocks the caller."""

    def __init__(self, root: str, queue_depth: int = 65536) -> None:
        self._root = root
        self._queue: queue.Queue = queue.Queue(maxsize=max(1, queue_depth))
        self._dropped = 0
        self._written = 0
        self._offered = 0
        self._counter_lock = threading.Lock()
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()
        self._handles: dict = {}
        self._started = False

    def start(self) -> None:
        if self._started:
            return
        self._started = True
        self._thread = threading.Thread(
            target=self._run, name="measure-writer", daemon=True
        )
        self._thread.start()

    def offer(self, stream: str, record: dict) -> bool:
        try:
            self._queue.put_nowait((stream, record))
        except queue.Full:
            with self._counter_lock:
                self._dropped += 1
            return False
        with self._counter_lock:
            self._offered += 1
        return True

    def flush(self, timeout_s: float = 5.0) -> dict:
        deadline = time.monotonic() + max(0.0, timeout_s)
        while time.monotonic() < deadline:
            with self._counter_lock:
                settled = self._written + self._dropped
                offered = self._offered
            if settled >= offered and self._queue.empty():
                break
            time.sleep(0.005)
        # Drain whatever remains synchronously so flush is reliable.
        self._drain_once()
        # Make drained records visible to readers; durability (fsync/close)
        # stays on stop() and marker paths only.
        for handle in list(self._handles.values()):
            try:
                handle.flush()
            except OSError:
                pass
        with self._counter_lock:
            return {"written": self._written, "dropped": self._dropped}

    def stop(self, drain: bool = True) -> dict:
        if drain:
            self.flush()
        else:
            self._drain_drop()
        self._stop.set()
        thread, self._thread = self._thread, None
        if thread is not None and thread.is_alive():
            thread.join(timeout=5.0)
        for handle in self._handles.values():
            try:
                handle.close()
            except OSError:
                pass
        self._handles = {}
        self._started = False
        with self._counter_lock:
            return {"written": self._written, "dropped": self._dropped}

    @property
    def dropped(self) -> int:
        with self._counter_lock:
            return self._dropped

    @property
    def started(self) -> bool:
        return self._started

    def _path_for(self, stream: str) -> str:
        import os

        os.makedirs(self._root, exist_ok=True)
        return os.path.join(self._root, f"{stream}.jsonl")

    def _handle(self, stream: str):
        handle = self._handles.get(stream)
        if handle is None or handle.closed:
            handle = open(self._path_for(stream), "a", encoding="utf-8")
            self._handles[stream] = handle
        return handle

    def _write_one(self, stream: str, record: dict) -> None:
        try:
            line = json.dumps(record, ensure_ascii=False)
        except (TypeError, ValueError):
            self._dropped += 1
            return
        try:
            handle = self._handle(stream)
            handle.write(line + "\n")
            with self._counter_lock:
                self._written += 1
        except OSError:
            with self._counter_lock:
                self._dropped += 1

    def _drain_once(self) -> None:
        while True:
            try:
                stream, record = self._queue.get_nowait()
            except queue.Empty:
                break
            self._write_one(stream, record)

    def _drain_drop(self) -> None:
        while True:
            try:
                self._queue.get_nowait()
                with self._counter_lock:
                    self._dropped += 1
            except queue.Empty:
                break

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                stream, record = self._queue.get(timeout=0.1)
            except queue.Empty:
                continue
            self._write_one(stream, record)
            # Opportunistic batch drain keeps latency low without fsync churn.
            while True:
                try:
                    stream, record = self._queue.get_nowait()
                except queue.Empty:
                    break
                self._write_one(stream, record)
