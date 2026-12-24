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


def _load_dotenv_setdefault(env_path=None) -> None:
    """repo 루트 .env를 환경변수로 읽는다 (실제 환경변수가 우선).

    run.bat이 이미 export하므로 그 경로에서는 no-op이고, `python main.py`
    직접 실행 시에도 SENDER/KAFKA_CLIENT 등이 .env 기준으로 잡히게 한다.
    """
    path = Path(env_path) if env_path else Path(__file__).resolve().parent / ".env"
    try:
        lines = path.read_text(encoding="utf-8-sig").splitlines()
    except Exception:
        return
    for line in lines:
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        key = key.strip()
        if key and key not in _os.environ:
            _os.environ[key] = value.strip()


_load_dotenv_setdefault()

logging.basicConfig(
    level=getattr(logging,
                  (_os.getenv("LOG_LEVEL", "INFO") or "INFO").upper(),
                  logging.INFO),
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
# sim 배치 POST마다 httpx INFO 줄이 찍혀 콘솔이 도배된다 (DEBUG 요청 시에만 유지).
if (_os.getenv("LOG_LEVEL", "INFO") or "INFO").upper() != "DEBUG":
    logging.getLogger("httpx").setLevel(logging.WARNING)

# Optional file mirror (run.bat sets RECEIVER_LOG_FILE): the same records
# still print to the terminal, and also append to the file. Unset = no
# file (direct `python main.py` and tests stay side-effect free).
_log_file = (_os.getenv("RECEIVER_LOG_FILE", "") or "").strip()
if _log_file:
    try:
        _log_path = Path(_log_file)
        if str(_log_path.parent) not in ("", "."):
            _log_path.parent.mkdir(parents=True, exist_ok=True)
        _file_handler = logging.FileHandler(str(_log_path),
                                            encoding="utf-8")
        _file_handler.setFormatter(logging.Formatter(
            "%(asctime)s %(levelname)s %(name)s: %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S"))
        logging.getLogger().addHandler(_file_handler)
    except Exception:
        pass  # fail-open: terminal logging still works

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
    fwd = comp.forwarder
    # 4.4절 fast-path: opcua_json 신호 원형이면 정규화를 거치지 않고
    # Headers+Body 그대로 forwarder에 제출한다 (헤더 유실 방지).
    # 중계 전용: 판정 없음, 스풀 durable 기록까지 블로킹 제출.
    try:
        doc = getattr(raw, "decoded", None)
        if isinstance(doc, dict) and "Body" not in doc and "EquipmentId" in doc and "Node" in doc:
            body = doc
            headers = dict(getattr(raw, "headers", None) or {})
            if body.get("RunId") and "run-id" not in headers and "X-Run-Id" not in headers:
                headers["run-id"] = body["RunId"]
            if fwd is not None:
                import asyncio as _asyncio

                protocol = str(getattr(raw, "protocol", "REST") or "REST").upper()
                ok = await _asyncio.to_thread(
                    fwd.submit_signal, body, headers, protocol)
                if not ok:
                    raise GatewayInactive("forwarder inactive")
                return
        elif isinstance(doc, dict) and isinstance(doc.get("Body"), dict):
            if fwd is not None:
                import asyncio as _asyncio

                protocol = str(getattr(raw, "protocol", "REST") or "REST").upper()
                ok = await _asyncio.to_thread(
                    fwd.submit_signal, doc["Body"],
                    dict(getattr(raw, "headers", None) or {}), protocol)
                if not ok:
                    raise GatewayInactive("forwarder inactive")
                return
    except GatewayInactive:
        raise
    except Exception:
        pass
    ingress = comp.gateway_ingress
    if ingress is not None:
        await ingress.submit(raw)
        return
    raise GatewayInactive("receiver ingest inactive (forwarder down)")


async def _report_submit(item) -> None:
    """시험2 묶음 REST (:8081) → forwarder 제출 (표본 펼쳐 전송)."""
    comp = get_composition()
    if comp.forwarder is None:
        raise GatewayInactive("report lane inactive (forwarder down)")
    body = item.get("body", {}) if isinstance(item, dict) else {}
    headers = item.get("headers", {}) if isinstance(item, dict) else {}
    import asyncio as _asyncio

    ok = await _asyncio.to_thread(
        comp.forwarder.submit_report, body, dict(headers or {}), "REST")
    if not ok:
        raise GatewayInactive("forwarder inactive")


app.mount("/", build_gateway_app(_gateway_submit,
                                 submit_report=_report_submit))


# ---------------------------------------------------------------------------
# REST 게이트웨이 전용 프로세스 (RECEIVER_REST_WORKER_PROCESS=1 기본값)
#
# HTTP 수신 + 정규화 펌프를 메인 프로세스 밖에서 돌린다. 메인 프로세스의
# Kafka/MQTT 제출 스레드들과 GIL을 두고 경합하면 REST 응답이 밀려
# 송신측 설비별 순차 전송 페이스가 무너지므로 분리한다. 완성된 항목만
# 큐로 넘기고, 실제 스풀 커밋은 메인의 REST 인테이크 스레드가 한다.
# ---------------------------------------------------------------------------
import threading as _threading

_log = logging.getLogger("receiver.restgateway")
_rest_stop = _threading.Event()


def _gateway_worker_main(out_q, rest1_port, rest2_port) -> None:
    """REST 게이트웨이 워커 프로세스 진입점 (spawn 대상)."""
    import asyncio as _asyncio
    import queue as _queue
    import time as _time

    import uvicorn as _uv
    from fastapi import FastAPI as _FastAPI

    from app.services.gateway_ingest.ingress_service import (
        GatewayIngressService,
    )
    from app.services.gateway_ingest.types import BackpressureFull

    def _put(item) -> None:
        try:
            out_q.put_nowait(item)
        except _queue.Full:
            raise BackpressureFull("rest ingress queue full") from None

    def _publish(point) -> None:
        stream = getattr(point, "stream", None)
        _put(("point", {
            "equipment_id": getattr(stream, "equipment_id", None),
            "signal_id": getattr(stream, "signal_id", None),
            "equipment_type": getattr(point, "equipment_type", ""),
            "event_time": getattr(point, "event_time", 0),
            "message_id": getattr(point, "message_id", ""),
            "value": getattr(point, "value", None),
            "unit": getattr(point, "unit", ""),
            "source": getattr(point, "source", ""),
        }))

    ingress = GatewayIngressService(
        publish=_publish, epoch_base=int(_time.time() * 1000))

    async def _submit(raw) -> None:
        doc = getattr(raw, "decoded", None)
        headers = dict(getattr(raw, "headers", None) or {})
        protocol = str(getattr(raw, "protocol", "REST") or "REST").upper()
        # fast-path (main._gateway_submit와 동일 판정): 원형 그대로 큐로 넘긴다.
        if isinstance(doc, dict) and "Body" not in doc \
                and "EquipmentId" in doc and "Node" in doc:
            body = doc
            if body.get("RunId") and "run-id" not in headers \
                    and "X-Run-Id" not in headers:
                headers["run-id"] = body["RunId"]
            _put(("signal", body, headers, protocol))
            return
        if isinstance(doc, dict) and isinstance(doc.get("Body"), dict):
            _put(("signal", doc["Body"], headers, protocol))
            return
        await ingress.submit(raw)

    async def _report(item) -> None:
        body = item.get("body", {}) if isinstance(item, dict) else {}
        headers = item.get("headers", {}) if isinstance(item, dict) else {}
        _put(("report", body, headers))

    gw_app = _FastAPI()
    gw_app.mount("/", build_gateway_app(_submit, submit_report=_report))

    async def _serve() -> None:
        await ingress.start()
        servers = []
        for port in dict.fromkeys((int(rest1_port), int(rest2_port))):
            cfg = _uv.Config(gw_app, host="0.0.0.0", port=port,
                             log_level="warning", timeout_keep_alive=65)
            servers.append(_uv.Server(cfg))
        try:
            await _asyncio.gather(*(s.serve() for s in servers))
        finally:
            await ingress.stop()

    try:
        _asyncio.run(_serve())
    except KeyboardInterrupt:
        pass


def _point_from_dict(d: dict):
    from types import SimpleNamespace as _NS

    return _NS(
        stream=_NS(equipment_id=d.get("equipment_id"),
                   signal_id=d.get("signal_id")),
        equipment_type=d.get("equipment_type", ""),
        process_zone="",
        event_time=d.get("event_time", 0),
        message_id=d.get("message_id", ""),
        value=d.get("value"),
        unit=d.get("unit", ""),
        source=d.get("source", ""),
    )


def _rest_intake_loop(out_q) -> None:
    """메인 프로세스 REST 인테이크: 큐 항목을 forwarder에 제출한다."""
    comp = get_composition()
    while comp.forwarder is None and not _rest_stop.is_set():
        _rest_stop.wait(0.1)
    while not _rest_stop.is_set():
        try:
            item = out_q.get(timeout=0.5)
        except Exception:
            continue
        try:
            fwd = comp.forwarder
            if fwd is None:
                continue
            kind = item[0]
            if kind == "signal":
                fwd.submit_signal(item[1], item[2], item[3])
            elif kind == "report":
                fwd.submit_report(item[1], item[2], "REST")
            elif kind == "point":
                comp._forward_point(_point_from_dict(item[1]))
        except Exception as exc:
            _log.warning("rest intake item failed: %s: %s",
                         type(exc).__name__, exc)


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
    # REST 게이트웨이 전용 프로세스 (기본값 on, RECEIVER_REST_WORKER_PROCESS=0이면
    # 종전대로 같은 프로세스의 스레드 서버가 REST 포트를 연다).
    rest_proc_on = (_os.getenv("RECEIVER_REST_WORKER_PROCESS", "1")
                    or "1").strip().lower() not in ("0", "false", "no", "off")
    gw_proc = None
    gw_ctx = None
    rest_q = None

    def _spawn_gw():
        proc = gw_ctx.Process(target=_gateway_worker_main,
                              args=(rest_q, rest1, rest2), daemon=True)
        proc.start()
        _log.info("rest gateway worker process=%s", proc.pid)
        return proc

    if rest_proc_on:
        import multiprocessing as _mp

        gw_ctx = _mp.get_context("spawn")
        rest_q = gw_ctx.Queue(maxsize=100000)
        _rest_stop.clear()
        gw_proc = _spawn_gw()
        try:
            n_rest = int(_os.getenv("RECEIVER_REST_WORKERS", "2") or 2)
        except Exception:
            n_rest = 2
        for i in range(max(1, n_rest)):
            _th.Thread(target=_rest_intake_loop, args=(rest_q,),
                       daemon=True, name=f"rest-intake-{i}").start()
    targets = ([(bindc, ctl)] if rest_proc_on
               else [(bind1, rest1), (bind2, rest2), (bindc, ctl)])
    # 같은 포트 중복 제거 (개발 편의)
    seen = []
    for host, port in targets:
        if (host, port) not in seen:
            seen.append((host, port))
    servers = []
    for host, port in seen:
        # keep-alive 65s: PC3(Vantiq)는 최대 64개 연결을 재사용하며
        # 유휴 5초(uvicorn 기본값) 절단 시 매 요청이 새 연결이 되어
        # 3초 응답제한을 넘길 수 있다 (자기점검 목록 6.1 권고).
        cfg = _uv.Config(app, host=host, port=port, log_level="warning",
                         timeout_keep_alive=65)
        servers.append(_uv.Server(cfg))
    threads = []
    for srv in servers:
        t = _th.Thread(target=srv.run, daemon=True)
        t.start()
        threads.append(t)
    try:
        # join()에 막히면 Windows에서 Ctrl+C가 먹히지 않으므로
        # 짧은 타임아웃으로 반복해 신호를 확인한다.
        while any(t.is_alive() for t in threads):
            for t in threads:
                t.join(timeout=0.5)
            if gw_proc is not None and not gw_proc.is_alive():
                _log.error("rest gateway worker died (exitcode=%s); "
                           "respawning", gw_proc.exitcode)
                try:
                    gw_proc = _spawn_gw()
                except Exception as exc:
                    _log.error("rest gateway respawn failed: %s: %s",
                               type(exc).__name__, exc)
                    gw_proc = None
    except KeyboardInterrupt:
        # 서버에 종료를 알리고 워커 스레드들을 제한 시간 안에 정리한다.
        for srv in servers:
            try:
                srv.should_exit = True
            except Exception:
                pass
        import time as _time

        _deadline = _time.monotonic() + 10.0
        while any(t.is_alive() for t in threads) \
                and _time.monotonic() < _deadline:
            try:
                for t in threads:
                    t.join(timeout=0.5)
            except KeyboardInterrupt:
                break
    finally:
        _rest_stop.set()
        if gw_proc is not None:
            try:
                if gw_proc.is_alive():
                    gw_proc.terminate()
                gw_proc.join(timeout=3.0)
                if gw_proc.is_alive():
                    gw_proc.kill()
                    gw_proc.join(timeout=2.0)
            except Exception:
                pass
        # lifespan 종료가 이미 돌았다면 멱등하게 통과한다 (composition 락+가드).
        try:
            import asyncio as _aio

            _aio.run(get_composition().shutdown())
        except Exception:
            pass


if __name__ == "__main__":
    serve_all()
