"""Health/readiness projections (Agent 1).

Read-only: delegates to `RelayComposition` snapshot methods only.
"""

from __future__ import annotations

from fastapi import APIRouter
from fastapi.responses import JSONResponse

from app.composition import get_composition

router = APIRouter(tags=["health"])


@router.get("/health")
def get_health():
    return get_composition().health()


@router.get("/ready")
def get_ready():
    ok, body = get_composition().ready()
    return JSONResponse(status_code=200 if ok else 503, content=body)


@router.get("/health/postgres")
async def get_postgres_health():
    body = await get_composition().postgres_status()
    status = body.get("status", "unknown")
    code = 200 if status in ("healthy", "disabled") else 503
    return JSONResponse(status_code=code, content=body)
