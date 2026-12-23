"""CPU/메모리 샘플러 (사양서 9·10절, cpu.jsonl, 2초 간격, 전체 코어 대비 %).

- Receiver 프로세스 실측. 새 의존성 없음 (psutil 있으면 사용, 없으면
  os.times + Windows API 폴백).
- Omniverse 앱은 별도 프로세스(Kit)라 여기서는 null + note.
  Kit 쪽 확장에서 같은 2초 주기로 자신의 값을 합치면 완성된다.
"""
from __future__ import annotations

import os
import threading
import time


def _process_mem_mb() -> float | None:
    try:
        import psutil
        return round(psutil.Process().memory_info().rss / 1048576, 1)
    except Exception:
        pass
    try:  # Windows: WorkingSetSize (PROCESS_MEMORY_COUNTERS_EX)
        import ctypes
        import ctypes.wintypes as _wt

        class _Counters(ctypes.Structure):
            _fields_ = [
                ("cb", _wt.DWORD),
                ("PageFaultCount", _wt.DWORD),
                ("PeakWorkingSetSize", ctypes.c_size_t),
                ("WorkingSetSize", ctypes.c_size_t),
                ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                ("PagefileUsage", ctypes.c_size_t),
                ("PeakPagefileUsage", ctypes.c_size_t),
                ("PrivateUsage", ctypes.c_size_t),
            ]

        info = _Counters()
        info.cb = ctypes.sizeof(info)
        psapi = ctypes.windll.psapi
        psapi.GetProcessMemoryInfo.argtypes = [
            _wt.HANDLE, ctypes.POINTER(_Counters), _wt.DWORD]
        psapi.GetProcessMemoryInfo.restype = _wt.BOOL
        ok = psapi.GetProcessMemoryInfo(
            ctypes.windll.kernel32.GetCurrentProcess(),
            ctypes.byref(info), info.cb)
        if ok:
            return round(info.WorkingSetSize / 1048576, 1)
    except Exception:
        pass
    return None


def _cpu_times() -> tuple | None:
    try:
        t = os.times()
        return (float(t.user), float(t.system))
    except Exception:
        return None


class CpuSampler:
    def __init__(self, record_writer=None, interval_s: float = 2.0) -> None:
        self._record = record_writer
        self._interval = max(float(interval_s or 2.0), 0.5)
        try:
            self._cores = int(os.cpu_count() or 0)
        except Exception:
            self._cores = 0
        self.last: dict = {}  # 최근 측정값 (summary 박스용)
        self._stop = threading.Event()
        self._worker = threading.Thread(target=self._loop, daemon=True,
                                        name="cpu-sampler")

    def start(self) -> None:
        self._worker.start()

    def stop(self) -> None:
        self._stop.set()
        self._worker.join(timeout=5)

    def _loop(self) -> None:
        prev = _cpu_times()
        prev_wall = time.monotonic()
        while not self._stop.is_set():
            if self._stop.wait(self._interval):
                break
            cur = _cpu_times()
            wall = time.monotonic()
            pct = None
            try:
                if cur is not None and prev is not None:
                    dt = max(wall - prev_wall, 1e-6)
                    cores = max(self._cores, 1)
                    pct = round((cur[0] + cur[1] - prev[0] - prev[1])
                                / dt / cores * 100.0, 1)
            except Exception:
                pct = None
            prev, prev_wall = cur, wall
            mem = _process_mem_mb()
            self.last = {"cpu": pct, "mem": mem, "cores": self._cores}
            if self._record is None:
                continue
            try:
                import datetime as _dt
                _now = _dt.datetime.now(_dt.timezone.utc)
                _stamp = _now.strftime("%Y-%m-%dT%H:%M:%S.") + \
                    f"{_now.microsecond // 1000:03d}Z"
                self._record.append("cpu.jsonl", {
                    "Time": _stamp,
                    "Cores": self._cores,
                    "Receiver": {"CpuPct": pct, "MemMB": mem},
                    "Omniverse": {"CpuPct": None, "MemMB": None},
                    "note": ("omniverse runs in the Kit process; "
                             "sample it there on the same 2s cadence"),
                })
            except Exception:
                continue
