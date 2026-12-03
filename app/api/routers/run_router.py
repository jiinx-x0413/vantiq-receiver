"""시험 제어 API (11.1절). 127.0.0.1:8090 바인딩은 배포 설정에서 한다."""

from __future__ import annotations

from fastapi import APIRouter
from fastapi.responses import JSONResponse

from app.services.receiver2.control import RunControl

router = APIRouter(tags=["run-control"])
_control = RunControl(results_dir="./results")


@router.post("/run/start")
def run_start(body: dict):
    out = _control.start(body)
    status = out.pop("status", 200)
    return JSONResponse(status_code=status, content=out)


@router.post("/run/end")
def run_end(body: dict):
    out = _control.end(body, totals={})
    status = out.pop("status", 200)
    return JSONResponse(status_code=status, content=out)


@router.get("/status")
def run_status():
    return _control.status()
