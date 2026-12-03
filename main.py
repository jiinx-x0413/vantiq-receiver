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


@app.get("/test", include_in_schema=False)
def test_console():
    """시험 콘솔 페이지 (web/receiver-test.html). 서버와 같은 주소로 열면
    서버 주소 입력 없이 바로 통신한다."""
    return FileResponse(str(_TEST_PAGE), media_type="text/html")


async def _gateway_submit(raw) -> None:
    comp = get_composition()
    # 알림 없이 켜진 경우: nostart-<시각>에 arrivals/counts만 (11.1절 현장점검용)
    if comp.receiver is None:
        try:
            import datetime as _dt
            stamp = _dt.datetime.now(_dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            comp.open_run(f"nostart-{stamp}", 1, {"RunId": f"nostart-{stamp}", "Test": 1})
        except Exception:
            pass
    # 4.4절 fast-path: opcua_json 신호 원형이면 정규화를 거치지 않고
    # Headers+Body 그대로 시험1 엔진으로 넣는다 (헤더 유실 방지).
    try:
        doc = getattr(raw, "decoded", None)
        if isinstance(doc, dict) and "Body" not in doc and "EquipmentId" in doc and "Node" in doc:
            body = doc
            headers = dict(getattr(raw, "headers", None) or {})
            if body.get("RunId") and "run-id" not in headers and "X-Run-Id" not in headers:
                headers["run-id"] = body["RunId"]
            if comp.receiver is not None:
                import datetime as _dt
                ts = getattr(raw, "received_at_ms", 0) or 0
                try:
                    iso = (_dt.datetime(1970, 1, 1, tzinfo=_dt.timezone.utc)
                           + _dt.timedelta(milliseconds=int(ts))).isoformat(
                        timespec="milliseconds").replace("+00:00", "Z")
                except Exception:
                    iso = None
                comp.receiver.ingest_envelope(
                    {"Headers": headers, "Body": body},
                    protocol=str(getattr(raw, "protocol", "REST") or "REST").upper(),
                    received_at=iso,
                )
                return
        elif isinstance(doc, dict) and isinstance(doc.get("Body"), dict):
            if comp.receiver is not None:
                comp.receiver.ingest_envelope(
                    {"Headers": dict(getattr(raw, "headers", None) or {}),
                     "Body": doc["Body"]},
                    protocol=str(getattr(raw, "protocol", "REST") or "REST").upper(),
                )
                return
    except Exception:
        pass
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

    # 11.1절: 제어 127.0.0.1:8090이 기본. PORT가 있으면 그것을 쓴다.
    _port = int(os.getenv("PORT", os.getenv("CONTROL_PORT", "8090")))
    _host = os.getenv("HOST", "127.0.0.1")
    uvicorn.run("main:app", host=_host, port=_port)
