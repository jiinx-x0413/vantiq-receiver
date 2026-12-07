"""8절 QuestDB 벌크 적재 (권장안 ILP/HTTP 9000).

- 용도는 로깅뿐. 판단·화면은 DB를 다시 읽지 않는다.
- 시험1은 받은 표본 전부, 시험2는 묶음 Samples+Late 전부 (8절).
- 적재 스레드(LoadManager)가 1초마다 또는 5만 행마다 flush한다.
- flush할 때마다 db.jsonl에 행 수와 걸린 시간을 남긴다 (9절).
- addr 미설정 시 no-op (판단·채점에는 영향 없음).
"""
from __future__ import annotations

import time
import urllib.request


def _tag(value) -> str:
    return (str(value or "").replace(" ", "_").replace(",", ";")
            .replace("=", "_").replace('"', ""))


class QuestDBWriter:
    def __init__(self, addr: str = "", run_dir=None, test: int = 1,
                 run_id: str = "", db_jsonl=None) -> None:
        self.addr = (addr or "").strip()
        self.run_dir = run_dir
        self.test = test
        self.run_id = run_id
        self._db_jsonl = db_jsonl  # RecordWriter (있으면 그쪽으로 기록)
        self._buf: list[str] = []
        self._n_samples = 0
        self._n_bundles = 0
        self._n_events = 0

    def add_sample(self, ts_ms: int, equipment: str, zone: str, signal: str,
                   value, text: str = "", late: int = 0,
                   received_ms: int = 0) -> None:
        if isinstance(value, bool):
            v, t = (1 if value else 0), ""
        elif isinstance(value, (int, float)):
            v, t = value, ""
        else:
            v, t = 0, str(value).replace('"', "")
        line = (f"samples,run_id={_tag(self.run_id)},test={int(self.test)},"
                f"equipment={_tag(equipment)},zone={_tag(zone)},"
                f"signal={_tag(signal)} value={v},text=\"{t}\","
                f"late={int(late)}i {int(ts_ms) * 1_000_000}")
        self._buf.append(line)
        self._n_samples += 1
        if len(self._buf) >= 50000:
            self.flush()

    def add_bundle(self, ts_ms: int, equipment: str, seq: int,
                   state: str = "", sample_count: int = 0,
                   late_count: int = 0, closed_by: str = "") -> None:
        line = (f"bundles,run_id={_tag(self.run_id)},test={int(self.test)},"
                f"equipment={_tag(equipment)} seq={int(seq)}i,"
                f"sample_count={int(sample_count)}i,"
                f"late_count={int(late_count)}i,"
                f"state=\"{_tag(state)}\",closed_by=\"{_tag(closed_by)}\""
                f" {int(ts_ms) * 1_000_000}")
        self._buf.append(line)
        self._n_bundles += 1
        if len(self._buf) >= 50000:
            self.flush()

    def add_event(self, ts_ms: int, event_id: str = "", rule: str = "",
                  state: str = "", equipment: str = "") -> None:
        line = (f"events,run_id={_tag(self.run_id)},test={int(self.test)},"
                f"equipment={_tag(equipment)} rule=\"{_tag(rule)}\","
                f"state=\"{_tag(state)}\",event_id=\"{_tag(event_id)}\""
                f" {int(ts_ms) * 1_000_000}")
        self._buf.append(line)
        self._n_events += 1
        if len(self._buf) >= 50000:
            self.flush()

    def flush(self) -> dict:
        n = len(self._buf)
        n_s, n_b, n_e = self._n_samples, self._n_bundles, self._n_events
        t0 = time.perf_counter()
        if n and self.addr:
            try:
                data = ("\n".join(self._buf) + "\n").encode()
                req = urllib.request.Request(
                    self.addr.rstrip("/") + "/imp",
                    data=data, headers={"Content-Type": "text/plain"})
                urllib.request.urlopen(req, timeout=5).read()
            except Exception:
                pass  # 적재 실패가 판단·채점을 막지 않음 (8절: 로깅 전용)
        ms = (time.perf_counter() - t0) * 1000.0
        self._buf.clear()
        self._n_samples = self._n_bundles = self._n_events = 0
        rec = {"Rows": {"samples": n_s, "bundles": n_b, "events": n_e},
               "Ms": round(ms, 3)}
        stamp = time.strftime("%Y-%m-%DT%H:%M:%SZ", time.gmtime())
        if self._db_jsonl is not None:
            try:
                self._db_jsonl.append("db.jsonl", {**rec, "Time": stamp})
            except Exception:
                pass
        elif self.run_dir is not None:
            try:
                import json
                with open(f"{self.run_dir}/db.jsonl", "a",
                          encoding="utf-8") as f:
                    f.write(__import__("json").dumps(
                        {**rec, "Time": stamp}) + "\n")
            except Exception:
                pass
        return rec

    def pending(self) -> int:
        return len(self._buf)
