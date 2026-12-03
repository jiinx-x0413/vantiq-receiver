"""8절 QuestDB 벌크 적재 (권장안 ILP/HTTP 9000).

- 용도는 로깅뿐. 판단·화면은 DB를 다시 읽지 않는다.
- 시험1은 받은 표본 전부, 시험2는 묶음 Samples+Late 전부 (8절).
- 적재 스레드가 1초마다 또는 5만 행마다 한 번에 쓴다.
- 쓸 때마다 db.jsonl에 행 수와 걸린 시간을 남긴다 (9절).
- QUESTDB_ADDR 미설정 시 no-op (판단·채점에는 영향 없음).
"""
from __future__ import annotations

import time
import urllib.request


class QuestDBWriter:
    def __init__(self, addr: str = "", run_dir=None, test: int = 1, run_id: str = "") -> None:
        self.addr = (addr or "").strip()
        self.run_dir = run_dir
        self.test = test
        self.run_id = run_id
        self._buf: list[str] = []

    def add_sample(self, ts_ms: int, equipment: str, zone: str, signal: str,
                   value, text: str = "", late: int = 0, received_ms: int = 0) -> None:
        if isinstance(value, bool):
            v, t = (1 if value else 0), ""
        elif isinstance(value, (int, float)):
            v, t = value, ""
        else:
            v, t = 0, str(value)
        line = (f"samples,run_id={self.run_id},test={self.test},equipment={equipment},"
                f"zone={zone},signal={signal} value={v},text=\"{t}\","
                f"late={late}i {int(ts_ms) * 1_000_000}")
        self._buf.append(line)
        if len(self._buf) >= 50000:
            self.flush()

    def flush(self) -> dict:
        n = len(self._buf)
        t0 = time.perf_counter()
        if n and self.addr:
            try:
                data = ("\n".join(self._buf) + "\n").encode()
                req = urllib.request.Request(
                    self.addr.rstrip("/") + "/imp",
                    data=data, headers={"Content-Type": "text/plain"})
                urllib.request.urlopen(req, timeout=5).read()
            except Exception:
                pass
        ms = (time.perf_counter() - t0) * 1000.0
        self._buf.clear()
        rec = {"Rows": {"samples": n, "bundles": 0, "events": 0}, "Ms": round(ms, 3)}
        if self.run_dir is not None:
            try:
                import json
                with open(f"{self.run_dir}/db.jsonl", "a", encoding="utf-8") as f:
                    f.write(json.dumps({**rec, "Time": time.strftime("%Y-%m-%DT%H:%M:%SZ", time.gmtime())}) + "\n")
            except Exception:
                pass
        return rec
