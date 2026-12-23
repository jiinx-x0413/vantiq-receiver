"""시험 제어 API (11.1절). 127.0.0.1:8090 바인딩은 배포 설정에서 한다.

중계 전용: 상태·최신값·이벤트 링은 forwarder에서 읽고, 판정/기록은 없다.
"""

from __future__ import annotations

from fastapi import APIRouter
from fastapi.responses import JSONResponse

from app.composition import get_composition

router = APIRouter(tags=["run-control"])


def _control():
    """단일 RunControl (composition 소유, plan_hash 결선됨)."""
    return get_composition().control


def _forwarder():
    return get_composition().forwarder


@router.post("/run/start")
def run_start(body: dict):
    out = _control().start(body)
    status = out.pop("status", 200)
    if status == 200:
        # 브로커 lane을 연다 (Test1=1번, Test2=3번 브로커).
        try:
            get_composition().open_run(
                body.get("RunId", ""), int(body.get("Test", 1)), body)
        except Exception:
            pass
        # 11.1절 Ready: Kafka 할당 + MQTT SUBACK + REST 대기 (최대 30초).
        try:
            ready = get_composition().lanes_readiness(30.0)
        except Exception:
            ready = {"ready": False}
        if not ready.get("ready"):
            # Roll the run back so a retry is not stuck at 409.
            try:
                get_composition().stop_lanes()
                get_composition().close_run()
                _control().state = "Idle"
            except Exception:
                pass
            return JSONResponse(status_code=503, content={
                "Ready": False, "lanes": ready,
                "Error": "NotReady",
            })
        out = {"Ready": True, "lanes": ready}
    return JSONResponse(status_code=status, content=out)


def _received_total() -> int:
    lanes = get_composition().lanes_stats() or {}
    total = 0
    for row in lanes.values():
        if isinstance(row, dict):
            total += int(row.get("received", 0) or 0)
    return total


@router.post("/run/end")
def run_end(body: dict):
    import time as _time

    comp = get_composition()
    # 종료 알림 뒤 quiet_s 동안 새 수신이 없을 때까지 대기 (상한 30초).
    # 스풀에 남은 분은 계속 전송되며 유실되지 않는다.
    try:
        import json as _cfg_json
        from pathlib import Path as _cfg_path
        _conf = _cfg_json.loads(
            (_cfg_path(__file__).resolve().parents[3]
             / "configs" / "receiver2.json").read_text(
                 encoding="utf-8"))
        quiet_s = float(_conf.get("end_drain_quiet_s", 5) or 5)
    except Exception:
        quiet_s = 5.0
    deadline = _time.monotonic() + 30.0
    last_seen = _received_total()
    last_change = _time.monotonic()
    while _time.monotonic() < deadline:
        _time.sleep(0.2)
        now_seen = _received_total()
        if now_seen != last_seen:
            last_seen = now_seen
            last_change = _time.monotonic()
        elif _time.monotonic() - last_change >= quiet_s:
            break
    try:
        comp.stop_lanes()
    except Exception:
        pass
    try:
        comp.close_run()  # DB 싱크 flush/stop (활성 시에만; fail-open)
    except Exception:
        pass
    try:
        totals = comp.run_totals()
    except Exception:
        totals = {}
    run_id = _control().run_id
    out = _control().end(body, totals=totals)
    status = out.pop("status", 200)
    if status == 200 and run_id:
        # Fold sim evidence into <RunId>/evidence (best-effort, async).
        try:
            comp.collect_evidence(run_id)
        except Exception:
            pass
    return JSONResponse(status_code=status, content=out)


@router.get("/status")
def run_status():
    comp = get_composition()
    received = queue_len = events = 0
    fwd = comp.forwarder
    if fwd is not None:
        st = fwd.stats()
        received = int(st.get("received_telemetry", 0)) + int(
            st.get("received_events", 0))
        spool = st.get("spool") or {}
        queue_len = int(spool.get("telemetry", 0))
        events = int(spool.get("event", 0))
    return _control().status(received=received, queue=queue_len,
                             events=events)


@router.get("/latest")
def run_latest(limit: int = 700, equipment: str = ""):
    """최신값 스냅샷 (디버그/뷰어 호환)."""
    comp = get_composition()
    if comp.forwarder is None:
        return {"latest": {}}
    snap = comp.forwarder.latest_snapshot(
        equipment=equipment, limit=limit)
    return {"latest": snap}


@router.get("/events")
def run_events(since: int = 0, limit: int = 200):
    """최근 판정이벤트 링 (디버그 호환). since=마지막 _seq."""
    comp = get_composition()
    if comp.forwarder is None:
        return {"events": [], "latest_seq": 0}
    try:
        items, latest = comp.forwarder.events_since(since, limit)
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
    """서버 자가진단: 브로커·sim·스풀 도달/쓰기만 본다."""
    import os
    from concurrent.futures import ThreadPoolExecutor
    from pathlib import Path
    from urllib.parse import urlparse

    root = Path(__file__).resolve().parents[3]
    out: dict = {}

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

    sender = os.getenv("SENDER", "192.168.0.169")
    edge = os.getenv("EDGE", "192.168.0.150")
    ingest_url = (os.getenv("PRODUCT_INGEST_URL", "")
                  or "http://127.0.0.1:3000/api/ingest")
    parsed = urlparse(ingest_url)
    sim_host = parsed.hostname or "127.0.0.1"
    sim_port = parsed.port or 3000

    probes = {"sk": (sender, 9092), "sm": (sender, 1883),
              "ek": (edge, 9092), "em": (edge, 1883),
              "sim": (sim_host, sim_port)}
    opened: dict = {}
    with ThreadPoolExecutor(max_workers=5) as pool:
        futs = {k: pool.submit(_tcp_open, h, p)
                for k, (h, p) in probes.items()}
        for k, f in futs.items():
            try:
                opened[k] = bool(f.result(timeout=5))
            except Exception:
                opened[k] = False
    out["brokers"] = {
        "sender_kafka": {"host": sender, "port": 9092, "open": opened["sk"]},
        "sender_mqtt": {"host": sender, "port": 1883, "open": opened["sm"]},
        "edge_kafka": {"host": edge, "port": 9092, "open": opened["ek"]},
        "edge_mqtt": {"host": edge, "port": 1883, "open": opened["em"]},
    }
    out["sim"] = {"host": sim_host, "port": sim_port,
                  "reachable": opened["sim"]}

    comp = get_composition()
    out["gateway"] = {"lane_open": comp.gateway_ingress is not None}
    out["run"] = {"run_id": comp.control.run_id, "state": comp.control.state}
    try:
        out["lanes"] = comp.lanes_stats()
    except Exception:
        out["lanes"] = {}
    try:
        if comp.forwarder is not None:
            out["forwarder"] = comp.forwarder.stats()
    except Exception:
        pass
    return out


@router.get("/files")
def run_files(run: str = ""):
    """results/<RunId>/run.json 등 잔존 파일 목록 (호환)."""
    import re
    from pathlib import Path

    if run and not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", run):
        return {"run": run, "error": "bad run name", "files": []}
    root = Path(__file__).resolve().parents[3]
    d = root / "results" / run if run else root / "results"
    files = []
    if d.is_dir():
        for p in sorted(d.iterdir()):
            if not p.is_file():
                continue
            files.append({"name": p.name, "bytes": p.stat().st_size})
    return {"run": run, "files": files}
