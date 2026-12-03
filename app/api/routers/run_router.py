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
                body.get("RunId", ""), int(body.get("Test", 1)))
        except Exception:
            pass
    return JSONResponse(status_code=status, content=out)


@router.post("/run/end")
def run_end(body: dict):
    comp = get_composition()
    totals = {}
    if comp.receiver is not None:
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
def run_latest(limit: int = 100):
    """Omniverse 앱 1초 스냅샷용 최신값표 (7절)."""
    return get_composition().latest(limit=limit)


@router.get("/stats")
def run_stats():
    return get_composition().stats()
