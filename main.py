"""5번 수신 프로그램 entrypoint (2차 시험).

FastAPI `app` + lifespan (composition startup/shutdown).
- 제품 평면: health + run 제어 + 조회 (/run/start|end, /status, /latest,
  /events → 127.0.0.1:8090 바인딩은 배포에서)
- 수신 평면: gateway_ingest 마운트 (Kafka/MQTT lane + REST 8080/8081,
  즉시 2xx)

포트 (configs/receiver2.json, 방화벽은 11.3절):
- 8080 (0.0.0.0): 시험1 REST /api/v1/telemetry/<설비> — 1번에서만 허용
- 8081 (0.0.0.0): 시험2 REST /api/v1/report/<설비> — 3번에서만 허용
- 8090 (127.0.0.1): 제어·조회 — 5번 안에서만
같은 app을 3개 포트에 올린다. 경로는 path로 구분되므로 충돌 없다.
"""

from __future__ import annotations

import logging
import os as _os
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import FileResponse

logging.basicConfig(
    level=getattr(logging,
                  (_os.getenv("LOG_LEVEL", "INFO") or "INFO").upper(),
                  logging.INFO),
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)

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


async def _report_submit(item) -> None:
    """시험2 묶음 REST (:8081) → 수신 프로그램 ① (6.1절)."""
    comp = get_composition()
    if comp.receiver is None:
        raise GatewayInactive("report lane inactive (no run open)")
    body = item.get("body", {}) if isinstance(item, dict) else {}
    headers = item.get("headers", {}) if isinstance(item, dict) else {}
    import datetime as _dt
    now = _dt.datetime.now(_dt.timezone.utc)
    iso = now.strftime("%Y-%m-%dT%H:%M:%S.") + f"{now.microsecond // 1000:03d}Z"
    comp.receiver.ingest_report(body, dict(headers or {}),
                               protocol="REST", received_at=iso)


app.mount("/", build_gateway_app(_gateway_submit,
                                 submit_report=_report_submit))


def _ports() -> tuple:
    """(rest1_port, rest1_bind, rest2_port, rest2_bind, ctl_port, ctl_bind)."""
    import json as _json

    conf = {}
    try:
        conf = _json.loads((Path(__file__).resolve().parent
                            / "configs" / "receiver2.json").read_text(
                                encoding="utf-8"))
    except Exception:
        pass
    import os as _os
    rest1 = int(_os.getenv("REST_PORT_1", conf.get("rest_port_test1", 8080)))
    rest2 = int(_os.getenv("REST_PORT_2", conf.get("rest_port_test2", 8081)))
    ctl = int(_os.getenv("CONTROL_PORT", _os.getenv("PORT",
                                                   conf.get("control_port",
                                                            8090))))
    return rest1, "0.0.0.0", rest2, "0.0.0.0", ctl, "127.0.0.1"


def serve_all() -> None:
    """같은 app을 3개 포트에 올린다 (스레드별 uvicorn+루프)."""
    import threading as _th

    import uvicorn as _uv

    rest1, bind1, rest2, bind2, ctl, bindc = _ports()
    targets = [(bind1, rest1), (bind2, rest2), (bindc, ctl)]
    # 같은 포트 중복 제거 (개발 편의)
    seen = []
    for host, port in targets:
        if (host, port) not in seen:
            seen.append((host, port))
    servers = []
    for host, port in seen:
        cfg = _uv.Config(app, host=host, port=port, log_level="warning")
        servers.append(_uv.Server(cfg))
    threads = []
    for srv in servers:
        t = _th.Thread(target=srv.run, daemon=True)
        t.start()
        threads.append(t)
    try:
        for t in threads:
            t.join()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    serve_all()
