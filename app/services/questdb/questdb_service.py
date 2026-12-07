"""QuestDB service: the only public entry to the questdb module.

Facade over QuestDBWriter (ILP/HTTP bulk). Mirrors the legacy
1차 services' shape (construct cheaply, initialize() connects,
close() is idempotent) so the load pipeline treats every DATABASE
backend identically.

Fail-open contract (2차 로깅 전용, 8절):
- initialize() never raises. No URL, unreachable host, or an auth
  error (401/403) disables the backend with a reason; writes then
  skip the POST while db.jsonl rows are still recorded.
- 판단·채점은 DB를 거치지 않으므로 적재 실패가 결과를 막지 않는다.
"""

from __future__ import annotations

import os
import socket
import time
import urllib.parse
import urllib.request
from typing import Any


def resolve_url(explicit: str = "") -> str:
    """QUESTDB_URL 우선, QUESTDB_ADDR 폴백, 둘 다 비면 config json.

    셋 다 비어 있으면 '' (적재 스킵, fail-open).
    """
    url = (explicit or os.getenv("QUESTDB_URL", "")
           or os.getenv("QUESTDB_ADDR", "")).strip()
    if url:
        return url
    try:
        import json as _json
        from pathlib import Path as _Path
        cfg = _Path(__file__).resolve().parent / "config" / "questdb.json"
        if cfg.is_file():
            data = _json.loads(cfg.read_text(encoding="utf-8"))
            return str(data.get("url", "") or "").strip()
    except Exception:
        pass
    return ""


class QuestDBService:
    """Single-instance facade. Construct cheaply; initialize() probes."""

    def __init__(self, url: str = "", *, run_id: str = "",
                 test: int = 1, db_jsonl=None) -> None:
        from app.services.questdb.writer import QuestDBWriter
        self.url = resolve_url(url)
        self._writer = QuestDBWriter(addr=self.url, test=test,
                                     run_id=run_id, db_jsonl=None)
        self._db_jsonl = db_jsonl
        self._initialized = False
        self._ok = False
        self._reason = "not-initialized"
        self._status: dict = {}

    @property
    def is_initialized(self) -> bool:
        return self._initialized

    @property
    def available(self) -> bool:
        return self._initialized and self._ok

    @property
    def disable_reason(self) -> str:
        return self._reason

    def initialize(self) -> dict:
        """Probe reachability. Never raises; disables on any failure."""
        if self._initialized:
            return dict(self._status)
        if not self.url:
            self._finish(False, "no-url",
                         {"ok": False, "reason": "no-url"})
            return dict(self._status)
        try:
            parts = urllib.parse.urlparse(self.url)
            host = parts.hostname or "localhost"
            port = parts.port or 9000
            with socket.create_connection((host, port), timeout=2.0):
                pass
        except Exception as exc:
            self._finish(False, f"unreachable: {type(exc).__name__}",
                         {"ok": False, "reason": "unreachable"})
            return dict(self._status)
        # HTTP 관문 확인. /status가 없으면(구버전) TCP 도달로 통과.
        try:
            base = f"{parts.scheme or 'http'}://{parts.netloc}"
            req = urllib.request.Request(
                base.rstrip("/") + "/status",
                headers={"Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=3.0) as res:
                code = getattr(res, "status", 200)
                if code in (401, 403):
                    self._finish(False, "auth",
                                 {"ok": False, "reason": "auth"})
                    return dict(self._status)
        except Exception as exc:
            code = getattr(exc, "code", None)
            if code in (401, 403):
                self._finish(False, "auth",
                             {"ok": False, "reason": "auth"})
                return dict(self._status)
            # 404(구버전 status 없음) 등은 TCP 도달로 통과, 그 외도
            # 첫 flush가 가린다 — disable하지 않는다.
        self._finish(True, "",
                     {"ok": True, "url": self._redacted_url()})
        return dict(self._status)

    def _finish(self, ok: bool, reason: str, status: dict) -> None:
        self._ok = ok
        self._reason = reason
        self._status = status
        self._initialized = True

    def _redacted_url(self) -> str:
        try:
            parts = urllib.parse.urlparse(self.url)
            netloc = parts.hostname or ""
            if parts.port:
                netloc += f":{parts.port}"
            return f"{parts.scheme or 'http'}://{netloc}{parts.path or ''}"
        except Exception:
            return "questdb"

    # -- 쓰기 (버퍼링, POST는 flush 때) --
    def write_samples(self, rows: list) -> int:
        n = 0
        for r in rows:
            try:
                self._writer.add_sample(
                    r["ts"], r["equipment"], r.get("zone", ""),
                    r["signal"], r.get("value"), late=int(r.get("late", 0)),
                    received_ms=int(r.get("received", 0) or 0))
                n += 1
            except Exception:
                continue
        return n

    def write_bundles(self, rows: list) -> int:
        n = 0
        for r in rows:
            try:
                self._writer.add_bundle(
                    r["ts"], r["equipment"], int(r.get("seq", 0) or 0),
                    r.get("state", ""),
                    int(r.get("sample_count", 0) or 0),
                    int(r.get("late_count", 0) or 0),
                    r.get("closed_by", ""))
                n += 1
            except Exception:
                continue
        return n

    def write_events(self, rows: list) -> int:
        n = 0
        for r in rows:
            try:
                self._writer.add_event(
                    r["ts"], r.get("event_id", ""), r.get("rule", ""),
                    r.get("state", ""), r.get("equipment", ""))
                n += 1
            except Exception:
                continue
        return n

    def flush(self) -> dict:
        """버퍼 POST. 비활성화면 카운트만 버리고 skip 기록."""
        if not self.available:
            pending = self._writer.pending()
            try:
                self._writer._buf.clear()
                self._writer._n_samples = self._writer._n_bundles = \
                    self._writer._n_events = 0
            except Exception:
                pass
            rec = {"Rows": {"samples": 0, "bundles": 0, "events": 0},
                   "Ms": 0.0, "skipped": self._reason,
                   "pending_dropped": pending}
            self._emit_db_jsonl(rec)
            return rec
        t0 = time.perf_counter()
        rec = self._writer.flush()  # Rows/Ms 포함
        rec["Ms"] = round((time.perf_counter() - t0) * 1000.0, 3)
        self._emit_db_jsonl(rec)
        return rec

    def _emit_db_jsonl(self, rec: dict) -> None:
        if self._db_jsonl is None:
            return
        try:
            import time as _t
            stamp = _t.strftime("%Y-%m-%dT%H:%M:%SZ", _t.gmtime())
            self._db_jsonl.append("db.jsonl",
                                  {**rec, "Time": stamp, "backend": "questdb"})
        except Exception:
            pass

    def pending(self) -> int:
        try:
            return self._writer.pending()
        except Exception:
            return 0

    def status(self) -> dict:
        return {"backend": "questdb", "available": self.available,
                "reason": self._reason,
                "status": dict(self._status)}

    async def close(self) -> None:
        try:
            self.flush()
        except Exception:
            pass

    def close_sync(self) -> None:
        try:
            self.flush()
        except Exception:
            pass
