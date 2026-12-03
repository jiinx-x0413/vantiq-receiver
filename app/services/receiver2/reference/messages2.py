"""UTC 밀리초, 1차 OPC UA 메시지와 파일용 전송 메타데이터."""
from datetime import UTC, datetime, timedelta
from functools import lru_cache
from hashlib import sha256
from uuid import UUID

from .catalog2 import catalog

T0_DEFAULT = "2026-12-15T01:30:00.000Z"
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


@lru_cache(16384)
def epoch_ms(value):
    if isinstance(value, int):
        return value
    t = value if isinstance(value, datetime) else datetime.fromisoformat(value)
    if t.tzinfo is None or t.microsecond % 1000:
        raise ValueError(f"시간대가 있는 밀리초 시각이 필요합니다: {value}")
    delta = t - EPOCH
    return (delta.days * 86400 + delta.seconds) * 1000 + delta.microseconds // 1000


@lru_cache(16384)
def iso(ms):
    return (EPOCH + timedelta(milliseconds=ms)).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def default_run(t0):
    local = (EPOCH + timedelta(milliseconds=epoch_ms(t0), hours=9)).strftime("%Y%m%d-%H%M%S")
    return f"R2-{local}-1"


def stable_uuid(name):
    # UUIDv4 비트 배치에 고정 입력의 SHA-256 비트를 넣어 파일을 재현한다.
    return str(UUID(bytes=sha256(name.encode()).digest()[:16], version=4))


@lru_cache(4096)
def _route(unit, run_id, rest_path):
    r = catalog().route(unit)
    protocol = r["protocol"]
    headers = dict(r.get("headers", r.get("properties", {})))
    headers["X-Run-Id" if protocol == "REST" else "run-id"] = run_id
    topic = r.get("topic") or (rest_path or r["path"])
    return dict(Transport=protocol, Topic=topic, Key=r.get("record_key"), Headers=headers)


def make_message(seed, unit, signal, source_ms, value, run_id, rest_path=None):
    cat = catalog()
    body = cat.body_template(unit, signal).copy()
    node = dict(body["Node"], Value=value, SourceTimestamp=iso(source_ms))
    body.update(MessageId=stable_uuid(f"{run_id}/{seed}/{unit}/{signal}/{source_ms}"), Node=node)
    route = _route(unit, run_id, rest_path)
    return dict(route, Headers=route["Headers"].copy(), Body=body)


def run_header(message):
    headers = message["Headers"]
    return headers.get("run-id") or headers["X-Run-Id"]
