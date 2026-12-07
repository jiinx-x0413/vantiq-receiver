"""Gateway REST router — HTTP status mapping only.

POST /api/v1/telemetry/{equipment_id}:
  - path id not matching ^[A-Z][A-Z0-9_]*_\\d{3}$ -> 400 (no pump)
  - Content-Length or actual body bytes > max_body_bytes -> 413
  - body not JSON-parseable -> 400
  - otherwise build RawGatewayMessage(dialect from X-Schema-Dialect,
    hint=path id, payload=raw bytes) and await submit()
  - BackpressureFull -> 429 + Retry-After
  - success -> 202 {"accepted": True} (queue accept, not Isaac ack)

Normalize failures (hint mismatch, null value, bad fields) stay 2xx
here by design; the pump skips+counts them.
"""

import re
import time
from typing import Any, Awaitable, Callable

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from app.services.gateway_ingest.dialects import try_parse_json_object
from app.services.measurement import measurement as _measurement

_EQUIPMENT_ID_RE = re.compile(r"^[A-Z][A-Z0-9_]*_\d{3}$")


def build_gateway_app(
    submit: Callable[[Any], Awaitable[None]],
    max_body_bytes: int = 1_048_576,
    submit_report: Callable[[Any], Awaitable[None]] | None = None,
) -> FastAPI:
    from app.services.gateway_ingest.types import (
        BackpressureFull,
        GatewayInactive,
        RawGatewayMessage,
    )

    app = FastAPI()

    @app.post("/api/v1/telemetry/{equipment_id}", status_code=202)
    async def ingest_telemetry(equipment_id: str, request: Request) -> Any:
        started_s = time.perf_counter()
        if not _EQUIPMENT_ID_RE.match(equipment_id):
            return JSONResponse(
                status_code=400,
                content={"detail": f"invalid equipment_id: {equipment_id!r}"},
            )

        cl = request.headers.get("content-length")
        if cl is not None:
            try:
                if int(cl) > max_body_bytes:
                    return JSONResponse(
                        status_code=413,
                        content={"detail": "payload too large"},
                    )
            except (ValueError, TypeError):
                pass

        body: bytes = await request.body()
        if len(body) > max_body_bytes:
            return JSONResponse(
                status_code=413,
                content={"detail": "payload too large"},
            )

        try:
            doc = try_parse_json_object(body)
        except Exception:
            doc = None
        if doc is None:
            return JSONResponse(
                status_code=400,
                content={"detail": "invalid JSON body"},
            )

        dialect = request.headers.get("x-schema-dialect") or "opcua_json"
        run_id = request.headers.get("x-run-id") or request.headers.get("run-id")

        raw = RawGatewayMessage(
            dialect=dialect,
            equipment_id_hint=equipment_id,
            received_at_ms=int(time.time() * 1000),
            payload=body,
            decoded=doc,
            protocol="rest",
            headers={"X-Run-Id": run_id} if run_id else {},
        )
        try:
            await submit(raw)
        except GatewayInactive:
            return JSONResponse(
                status_code=503,
                content={"detail": "gateway mode inactive"},
            )
        except BackpressureFull:
            return JSONResponse(
                status_code=429,
                content={"detail": "queue full"},
                headers={"Retry-After": "1"},
            )
        _measurement().record_latency(
            stage="gateway_receive",
            seconds=time.perf_counter() - started_s,
            protocol="rest",
            sample_key=equipment_id,
        )
        return {"accepted": True}

    @app.post("/api/v1/report/{equipment_id}", status_code=202)
    async def ingest_report(equipment_id: str, request: Request) -> Any:
        """시험2 묶음 보고서 (6.1절, :8081). 받은 즉시 2xx, 처리는 뒤에."""
        started_s = time.perf_counter()
        if not _EQUIPMENT_ID_RE.match(equipment_id):
            return JSONResponse(
                status_code=400,
                content={"detail": f"invalid equipment_id: {equipment_id!r}"},
            )
        body: bytes = await request.body()
        if len(body) > max_body_bytes:
            return JSONResponse(
                status_code=413,
                content={"detail": "payload too large"},
            )
        try:
            doc = try_parse_json_object(body)
        except Exception:
            doc = None
        if not isinstance(doc, dict):
            return JSONResponse(
                status_code=400,
                content={"detail": "invalid JSON body"},
            )
        dialect = (request.headers.get("x-schema-dialect")
                   or "fab_report_v1")
        run_id = (request.headers.get("x-run-id")
                  or request.headers.get("run-id")
                  or doc.get("RunId"))
        headers = {"X-Schema-Dialect": dialect}
        if run_id:
            headers["X-Run-Id"] = run_id
        if submit_report is None:
            return JSONResponse(
                status_code=503,
                content={"detail": "report lane inactive"},
            )
        try:
            await submit_report({
                "equipment_id": equipment_id,
                "body": doc,
                "headers": headers,
            })
        except GatewayInactive:
            return JSONResponse(
                status_code=503,
                content={"detail": "report lane inactive"},
            )
        except BackpressureFull:
            return JSONResponse(
                status_code=429,
                content={"detail": "queue full"},
                headers={"Retry-After": "1"},
            )
        _measurement().record_latency(
            stage="gateway_receive",
            seconds=time.perf_counter() - started_s,
            protocol="rest",
            sample_key=equipment_id,
        )
        return {"accepted": True}

    return app
