"""5번 수신 프로그램 entrypoint (2차 시험).

FastAPI `app` + lifespan (composition startup/shutdown).
- 제품 평면: health + run 제어 (/run/start|end, /status → 127.0.0.1:8090 바인딩은 배포에서)
- 수신 평면: gateway_ingest 마운트 (Kafka/MQTT 구독 + REST 8080/8081, 즉시 2xx)
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import FileResponse

from app.api.routers.health_router import router as health_router
from app.api.routers.run_router import router as run_router
from app.composition import get_composition
from app.services.gateway_ingest.router import build_gateway_app
from app.services.gateway_ingest.types import GatewayInactive

_TEST_PAGE = Path(__file__).resolve().parent / "web" / "receiver-test.html"


@asynccontextmanager
async def lifespan(app: FastAPI):
    state = get_composition()
    await state.startup()
    app.state.composition = state
    yield
    await state.shutdown()


app = FastAPI(title="vantiq-receiver", lifespan=lifespan)
app.include_router(health_router)
app.include_router(run_router)


@app.get("/test-console", include_in_schema=False)
def test_console():
    """시험 콘솔 페이지 (web/receiver-test.html). 서버와 같은 주소로 열면
    서버 주소 입력 없이 바로 통신한다."""
    return FileResponse(str(_TEST_PAGE), media_type="text/html")


async def _gateway_submit(raw) -> None:
    comp = get_composition()
    ingress = comp.gateway_ingress
    if ingress is not None:
        await ingress.submit(raw)
        return
    vantiq = comp.vantiq_ingress
    if vantiq is not None:
        await vantiq.submit_telemetry(raw)
        return
    raise GatewayInactive("receiver ingest inactive (no run open)")


app.mount("/", build_gateway_app(_gateway_submit))


if __name__ == "__main__":
    import os

    import uvicorn

    uvicorn.run("main:app", host="0.0.0.0", port=int(os.getenv("PORT", "8001")))
