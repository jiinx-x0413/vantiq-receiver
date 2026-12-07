"""시험 제어 API (11.1절). 127.0.0.1:8090 바인딩은 배포 설정에서 한다."""

from __future__ import annotations

from fastapi import APIRouter
from fastapi.responses import JSONResponse

from app.composition import get_composition
from app.services.receiver2.control import RunControl

router = APIRouter(tags=["run-control"])
_control = RunControl(results_dir="./results")


@router.post("/run/start")
def run_start(body: dict):
    out = _control.start(body)
    status = out.pop("status", 200)
    if status == 200:
        # 수신 처리부를 연다 (Test 1=묶기·판단, 2=묶음 해석).
        try:
            get_composition().open_run(
                body.get("RunId", ""), int(body.get("Test", 1)), body)
        except Exception:
            pass
    return JSONResponse(status_code=status, content=out)


@router.post("/run/end")
def run_end(body: dict):
    comp = get_composition()
    totals = {}
    if comp.receiver is not None:
        try:
            # 5.6-9·10: 남은 타이머 + 열린 묶음 end 닫힘 후 Totals
            comp.receiver.finish_test1(body.get("EndedAt"))
            comp.receiver.flush_counts()
            # 8절/10절: DB 쓰기·CPU는 별도 lane이 없으면 빈 기록이라도 남긴다
            import json as _json
            from pathlib import Path as _Path
            rd = _Path("./results") / comp.receiver.run_id
            now_iso = body.get("EndedAt", "")
            if not (rd / "db.jsonl").is_file():
                (rd / "db.jsonl").write_text(
                    _json.dumps({"Time": now_iso, "Rows": {"samples": 0, "bundles": 0, "events": 0}, "Ms": 0}) + "\n",
                    encoding="utf-8")
            if not (rd / "cpu.jsonl").is_file():
                (rd / "cpu.jsonl").write_text(
                    _json.dumps({"Time": now_iso, "Cores": 0,
                                 "Receiver": {"CpuPct": 0, "MemMB": 0},
                                 "Omniverse": {"CpuPct": 0, "MemMB": 0}}) + "\n",
                    encoding="utf-8")
        except Exception:
            pass
        totals = comp.receiver.counters.totals()
    out = _control.end(body, totals=totals)
    status = out.pop("status", 200)
    return JSONResponse(status_code=status, content=out)


@router.get("/status")
def run_status():
    comp = get_composition()
    received = queue_len = events = 0
    if comp.receiver is not None:
        received = sum(comp.receiver.counters.received.values())
        queue_len = comp.receiver.input_queue.qsize()
        events = comp.receiver.event_queue.qsize()
    return _control.status(received=received, queue=queue_len, events=events)


@router.get("/latest")
def run_latest(limit: int = 700, equipment: str = ""):
    """Omniverse 앱 1초 스냅샷용 최신값표 (7절).

    Kit 신규모듈은 1초마다 폴링한다. equipment 지정 시 해당 설비의
    실시간 상세(선택 설비 상세 폴링, 기존 viewer와 같은 구조)에 쓴다.
    """
    comp = get_composition()
    if comp.receiver is None:
        return {"latest": {}}
    try:
        snap = comp.receiver.snapshot(
            equipment=equipment or None, limit=limit)
    except TypeError:
        snap = comp.receiver.snapshot()
    return {"latest": snap}


@router.get("/events")
def run_events(since: int = 0, limit: int = 200):
    """Omniverse 앱 즉시 이벤트 pull 평면 (7절).

    Kit 확장은 since(마지막 _seq)를 들고 폴링한다. push(POST)와 달리
    유실·순서역전 없이 따라잡기가 된다.
    """
    comp = get_composition()
    if comp.receiver is None:
        return {"events": [], "latest_seq": 0}
    try:
        items, latest = comp.receiver.events_since(since, limit)
    except Exception:
        return {"events": [], "latest_seq": 0}
    return {"events": items, "latest_seq": latest}


@router.get("/stats")
def run_stats():
    return get_composition().stats()


def _tcp_open(host: str, port: int, timeout: float = 0.6) -> bool:
    import socket

    try:
        with socket.create_connection((host, int(port)), timeout=timeout):
            return True
    except Exception:
        return False


@router.get("/checks")
def run_checks():
    """서버 자가진단 (시험 콘솔 자동체크용). 브로커·DB는 TCP 도달만 본다."""
    import os
    import re
    from pathlib import Path

    root = Path(__file__).resolve().parents[3]
    out: dict = {}

    rules = {}
    try:
        import yaml

        for name in ("rules2", "events2", "relations"):
            p = root / "rules2" / f"{name}.yaml"
            rules[name] = p.is_file()
        rel = yaml.safe_load((root / "rules2" / "relations.yaml").read_text(
            encoding="utf-8"))
        cfg = __import__("json").loads((root / "configs" / "receiver2.json").read_text(
            encoding="utf-8"))
        rules["plan_hash"] = str(rel.get("plan_hash", ""))
        rules["plan_hash_match"] = rules["plan_hash"] == str(cfg.get("plan_hash", ""))
    except Exception as exc:
        rules["error"] = f"{type(exc).__name__}: {exc}"
        rules["plan_hash_match"] = False
    ref = root / "app" / "services" / "receiver2" / "reference"
    rules["reference"] = all((ref / n).is_file()
                             for n in ("bucket.py", "refjudge.py"))
    out["rules"] = rules

    results = root / "results"
    try:
        results.mkdir(parents=True, exist_ok=True)
        probe = results / ".writable"
        probe.write_text("ok", encoding="utf-8")
        probe.unlink()
        out["results_dir"] = {"writable": True, "path": "results"}
    except Exception as exc:
        out["results_dir"] = {"writable": False,
                              "error": f"{type(exc).__name__}: {exc}"}

    backend = os.getenv("DATABASE", "postgres")
    target = {"host": "127.0.0.1", "port": 9042} if backend == "cassandra" \
        else {"host": "localhost", "port": 5432}
    sender = os.getenv("SENDER", "192.168.0.11")
    edge = os.getenv("EDGE", "192.168.0.13")
    # 5곳 동시 프로브 (순차 대기를 없앤다).
    from concurrent.futures import ThreadPoolExecutor

    probes = {"db": (target["host"], target["port"]),
              "sk": (sender, 9092), "sm": (sender, 1883),
              "ek": (edge, 9092), "em": (edge, 1883)}
    opened: dict = {}
    with ThreadPoolExecutor(max_workers=5) as pool:
        futs = {k: pool.submit(_tcp_open, h, p) for k, (h, p) in probes.items()}
        for k, f in futs.items():
            try:
                opened[k] = bool(f.result(timeout=5))
            except Exception:
                opened[k] = False
    out["db"] = {"backend": backend, **target, "reachable": opened["db"]}
    out["brokers"] = {
        "sender_kafka": {"host": sender, "port": 9092, "open": opened["sk"]},
        "sender_mqtt": {"host": sender, "port": 1883, "open": opened["sm"]},
        "edge_kafka": {"host": edge, "port": 9092, "open": opened["ek"]},
        "edge_mqtt": {"host": edge, "port": 1883, "open": opened["em"]},
    }

    comp = get_composition()
    out["gateway"] = {"lane_open": comp.gateway_ingress is not None}
    out["run"] = {"run_id": comp.control.run_id, "state": comp.control.state}
    return out


@router.get("/files")
def run_files(run: str = ""):
    """RESULTS_DIR/<RunId> 파일 목록+행수 (기록 검증용, 9절)."""
    import re
    from pathlib import Path

    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", run or ""):
        return {"run": run, "error": "bad run name", "files": []}
    root = Path(__file__).resolve().parents[3]
    d = root / "results" / run
    files = []
    if d.is_dir():
        for p in sorted(d.iterdir()):
            if not p.is_file() or p.suffix not in (".json", ".jsonl"):
                continue
            lines = 0
            try:
                with open(p, "rb") as f:
                    for _ in f:
                        lines += 1
            except Exception:
                pass
            files.append({"name": p.name, "bytes": p.stat().st_size,
                          "lines": lines})
    return {"run": run, "files": files}
