# 02 — Gateway Ingest Extension 아키텍처 설계

- 상태: 설계 스케치 (코드 수정 없음, `NotImplementedError` 스케치 기준)
- 선행 산출물: `docs/engineering/gateway-ingest/01-repository-analysis.md` — **리포지토리에 존재하지 않음을 확인**. 본 설계는 분석 문서가 아니라 실제 소스 직접 대조로 grounding했다:
  `main.py`, `app/composition.py`, `app/core/config.py`, `app/services/data_generation/facade.py`,
  `app/services/telemetry/models.py::TelemetryPoint`, `app/services/telemetry/mock_provider.py::MockProvider._emit`,
  `app/services/transport/{transport_service,batcher,message_queue,http_client,interfaces,transport_config}.py`,
  `configs/transport.json`, `.env.example`, `D:/vantiq/vantiq-mockdata/.../sender-config.yaml` + `build_config.py`,
  `D:/vantiq/vantiq-isaacsim/.../comms/product/ingest.py`.
- 설계 방식: arena 병렬 2후보 → cross-judge → 합성. Base는 후보 A(중앙 집중 deep module). 후보 B의 순수 정규화 로직과 라벨 카운터 관측만 graft했다.

## Problem

generate 모드(`DataGenerationFacade.tick_produce → RelayComposition._ingest_point → TransportService.publish → StreamStore → sender flush → POST /api/ingest`)를 그대로 살리면서,
gateway 모드(Kafka Consumer / MQTT Subscriber / REST Receiver → 공통 정규화 → **동일** ingest pipeline)를 추가해야 한다.

non-obvious한 제약:

1. `_ingest_point`는 단일 pump(`composition.py:536-553`)를 전제로 한다. `scheduler.start()`를 호출하지 않는 이유가 이중 구동 방지다. N개 어댑터가 직접 `_ingest_point`를 호출하면 `_last_seq` check-then-set(`composition.py:507-511`)과 `_latest.append`가 레이스를 일으킨다.
2. `MockProvider._emit(mock_provider.py:271-307)`이 per-stream `seq 0..`와 `message_id = equip|signal|boot_id|seq`를 만든다. `boot_id`는 매 부팅 새로 민팅되는 epoch(`composition.py:150-172 _read_or_init_epoch`, `data/.epoch` 재기록)다. gateway가 sequence를 따로 만들면 Isaac의 `(event_time, sequence)` watermark + `message_id` dedup(`ingest.py:195-290`)과 충돌한다.
3. `StreamStore(message_queue.py:43-64)`는 bounded(`queue.max_depth` 300000, `configs/transport.json`), TTL 30s, per-stream latest-wins coalescing(`snapshot_due:95-131`)이다. gateway 입력이 이 bound를 우회하면 무한 증식한다.
4. Isaac 수신 계약(`ingest.py:16-23, 59-130`)은 엄격하다: `equipment_id ^[A-Z][A-Z0-9_]*_\d{3}$`, `signal_id ^[A-Za-z0-9][A-Za-z0-9_-]*$`, `quality ∈ {GOOD,BAD,UNCERTAIN}`, `value ≠ null`, `sequence int ≥ 0`, envelope `messages[1..500]`, `schema_version "1.0"`. 위반은 400으로 전량 거부된다.
5. 송신 계약(`sender-config.yaml:69-94 transports`, `build_config.py:406-464 verify`)은 topic/path/header를 템플릿으로 규정한다. 하드코딩하면 3개 검증(메시지 재현 / 전송설정 / event-policies 입력 일치)이 깨진다.
6. `TransportService`는 모드 분기 밖에 있어야 한다. 출력 계층을 두벌로 만들면 배치(`split_batches`), envelope(`build_envelope`), 재시도(`map_status` 413-split/429-retry/400-drop) 정책이 fork된다.

## Usage (caller's view)

README를 먼저 읽는다고 가정하고, 호출자 코드부터 고정한다. 타입 스케치는 이 usage에서 유도되며, 불일치 시 usage를 따른다.

### Call site 1 — `RelayComposition.startup/shutdown` (유일한 통합점)

```python
# app/composition.py (기존 필드 + 2개 추가, TransportService는 분기 밖 유지)
self._transport: TransportService  # 기존 그대로, 분기 외부에서 생성
self._gateway_ingress: GatewayIngressService | None = None
self._gateway_adapters: list[SourceAdapter] = []

async def startup(self):
    # ... 기존: Settings.load() -> TransportTuning.load() -> TransportService(...) -> stack.enter(transport)
    if settings.data_source == "generate":
        self._facade = _build_facade(...)
        self._pump_task = asyncio.create_task(self._pump_loop())
    elif settings.data_source == "gateway":
        # facade 생성 금지, pump loop 생성 금지
        ingress = GatewayIngressService(
            publish=self._ingest_point,          # 기존 sink 재사용
            epoch_base=self._epoch,              # _read_or_init_epoch() 결과 그대로
            config=gateway_settings,             # 아래 §11
            queue_maxsize=derived_from_transport_tuning,
        )
        await ingress.start()
        adapters: list[SourceAdapter] = [
            KafkaIngestAdapter(ingress, kafka_conn, kafka_routes),
            MqttIngestAdapter(ingress, mqtt_conn, mqtt_routes),
            # REST는 별도 리스너가 아니다: 기존 FastAPI(8001)에 라우터만 추가되고,
            # 핸들러가 composition의 ingress를 찾아 submit()한다 (§6 참조).
        ]
        for a in adapters:
            await a.start()
        self._gateway_ingress, self._gateway_adapters = ingress, adapters
    else:
        raise RuntimeError(f"bad DATA_SOURCE={settings.data_source!r}")
```

```python
async def shutdown(self):
    for a in self._gateway_adapters:
        await a.stop()
    if self._gateway_ingress is not None:
        await self._gateway_ingress.stop()
    # ... 기존: pump cancel -> facade.stop() -> transport bounded drain (__aexit__)
```

### Call site 2 — 어댑터는 framing만 벗기고 `submit()` 한 줄

```python
# Kafka / MQTT / REST 핸들러 공통 형태 (어댑터는 TelemetryPoint를 만들지 않는다)
raw = RawGatewayMessage(
    dialect="opcua_json",
    equipment_id_hint="CMP_001",   # Kafka key / MQTT topic segment / REST path id
    received_at_ms=now_ms(),
    payload=raw_bytes,             # 검증 전 원문
)
try:
    await ingress.submit(raw)      # 가득 차면 BackpressureFull
except BackpressureFull:
    # Kafka: pause/resume, MQTT: drop-oldest+count, REST: HTTP 429 (아래 §9)
    ...
```

### Call site 3 — 테스트는 fake sink로 DIP 증명

```python
seen: list[TelemetryPoint] = []
svc = GatewayIngressService(publish=seen.append, epoch_base=BOOT, config=test_cfg, queue_maxsize=16)
await svc.start()
await svc.submit(RawGatewayMessage("opcua_json", "CMP_001", 0, opcua_bytes))
await svc.drain_for_test()
assert [p.seq for p in seen] == [0]
assert seen[0].message_id == f"CMP_001|platen_speed_rpm|{BOOT}|0"
```

## Shape

### 1. 최종 디렉터리 구조

기존 `app/services/<domain>/` 패턴을 따른다. gateway 전용 패키지 1개 + 기존 파일 2개 수정 + 라우터 1개 등록. 다른 위치에 gateway 코드를 흩뿌리지 않는다.

```
app/
  composition.py                 # 수정: DATA_SOURCE 분기 + ingress/adapters 생명주기 (TransportService는 분기 밖)
  core/config.py                 # 수정: Settings.data_source + GatewaySettings (fail-fast)
  api/routers/
    telemetry_router.py          # 기존 유지 (수정 없음)
    gateway_router.py            # 신규: POST /api/v1/telemetry/{equipment_id} (8001 in-process)
  services/
    gateway_ingest/              # 신규 패키지 (유일한 신규 코드 위치)
      __init__.py                # 공개 re-export (GatewayIngressService, SourceAdapter, RawGatewayMessage)
      types.py                   # NewType/Literal/frozen dataclass (로직 없음)
      dialects.py                # DialectStrategy Protocol + 레지스트리 + OpcuaJsonDialect
      normalize.py               # 순수 헬퍼 (B 후보 graft: 단위 테스트 가능한 private 함수들)
      ingress_service.py         # THE deep module: queue + pump + seq + dedup (단일 소유자)
      adapters.py                # KafkaIngestAdapter / MqttIngestAdapter / RestIngestAdapter shim
      config.py                  # GatewaySettings + sender-config.yaml 로더/검증 재사용 포인트
      router.py                  # gateway_router 본체 (어댑터 shim이 호출하는 submit 경로와 동일)
    transport/                   # 수정 없음
    telemetry/                   # 수정 없음 (TelemetryPoint, StreamId, Quality 재사용)
    data_generation/             # 수정 없음
configs/
  gateway.example.yaml           # 신규 예시 (실값 아님; 실값은 sender-config.yaml 복사본에서 주입)
  transport.json                 # 수정 없음 (queue_max_depth/TTL/batcher 상수는 그대로 참조)
```

`main.py`는 `gateway_router`를 `include_router`하는 한 줄만 추가한다. 새 uvicorn 리스너, 새 프로세스, 새 포트는 없다.

### 2. 신규 클래스 및 인터페이스 정의

`raise NotImplementedError` 스케치가 계약이다. 구현 단계에서 시그니처를 바꾸는 것은 설계 이탈로 취급하고, 바꾸려면 스케치가 틀렸는지 요구사항이 빠졌는지 먼저 답한다.

```python
# app/services/gateway_ingest/types.py — 로직 없음, 불변식만 타입에 인코딩
from dataclasses import dataclass
from typing import Literal, NewType

Dialect = Literal["opcua_json"]  # 1단계 지원 범위. dialect 추가 = 리터럴 확장 + 전략 등록 (OCP)
QualityWire = Literal["GOOD", "BAD", "UNCERTAIN"]  # ingest.py:51 _QUALITIES와 1:1
GatewayMessageId = NewType("GatewayMessageId", str)  # ingress_service만 생성 가능 (관례 + 리뷰로 강제)
EquipmentId = NewType("EquipmentId", str)  # ^[A-Z][A-Z0-9_]*_\d{3}$ (ingest.py:49) — normalize 경계에서 검증
SignalId = NewType("SignalId", str)        # ^[A-Za-z0-9][A-Za-z0-9_-]*$ (ingest.py:50) — normalize 경계에서 검증

@dataclass(frozen=True, slots=True)
class RawGatewayMessage:
    """어댑터 → ingress 경계. 검증 전 원문. TelemetryPoint가 아니다."""
    dialect: Dialect
    equipment_id_hint: str | None  # Kafka key / MQTT topic segment / REST path id (대조용 힌트)
    received_at_ms: int
    payload: bytes                # JSON 원문 (utf-8). 파싱은 dialect 전략이 한다

@dataclass(frozen=True, slots=True)
class NormalizedReading:
    """seq/message_id가 없는 미서열 상태. 시퀀싱은 ingress만 할 수 있다 (타입에 필드 없음)."""
    equipment_id: EquipmentId
    equipment_type: str
    signal_id: SignalId
    value: float | int | str | bool  # None 불가 — None이면 NormalizeError (ingest.py:77-78)
    unit: str
    quality: QualityWire
    event_time_ms: int               # Node.SourceTimestamp 파싱 결과; 실패 시 received_at_ms + 카운터

class GatewayError(Exception): ...
class NormalizeError(GatewayError): ...       # 400급: 스킵 + 카운트, 큐에 남기지 않음
class DialectUnsupported(GatewayError): ...   # 명확한 거부 (1단계 opcua_json 외)
class IdMismatch(GatewayError): ...           # hint vs body EquipmentId 충돌
class BackpressureFull(GatewayError): ...     # submit() put_nowait 실패
```

```python
# app/services/gateway_ingest/dialects.py — OCP 포인트
from typing import Protocol

class DialectStrategy(Protocol):
    dialect: Dialect
    def normalize(self, raw: RawGatewayMessage) -> NormalizedReading:
        raise NotImplementedError

def register_dialect(strategy: DialectStrategy) -> None:
    raise NotImplementedError  # TODO: _REGISTRY[discovered.dialect] = strategy (중복 등록 시 fail-fast)

def get_dialect(dialect: str) -> DialectStrategy:
    raise NotImplementedError  # TODO: _REGISTRY 조회, 없으면 DialectUnsupported

class OpcuaJsonDialect:
    """sender-config.yaml dialects.opcua_json.template 1:1 구현."""
    dialect: Dialect = "opcua_json"
    def normalize(self, raw: RawGatewayMessage) -> NormalizedReading:
        raise NotImplementedError
        # TODO pseudocode:
        # doc = json.loads(raw.payload)  # 실패 -> NormalizeError
        # node = doc["Node"] (dict 아니면 NormalizeError)
        # eid = _require_equipment_id(doc["EquipmentId"])  # regex 불일치 -> NormalizeError
        # if raw.equipment_id_hint and hint != eid: raise IdMismatch (정책 §4 참조)
        # sid = _require_signal_id(node.get("SignalId") or node.get("SignalID"))  # 둘 다 없으면 NormalizeError
        # value = node["Value"]; None이면 NormalizeError (value_mode static이어도 None 수신은 거부)
        # quality = {"Good": "GOOD", "Bad": "BAD", "Uncertain": "UNCERTAIN"}.get(node.get("StatusCode"), "UNCERTAIN")
        #   # StatusCode 누락/오타도 UNCERTAIN + 카운터 (BAD로 올리지 않는다 — 아래 §7)
        # event_time_ms = _parse_source_timestamp(node.get("SourceTimestamp"), raw.received_at_ms)
        # unit = str(node.get("EngineeringUnits") or "")
        # etype = str(doc.get("EquipmentType") or "") (빈 값이면 NormalizeError)
        # return NormalizedReading(...)
```

```python
# app/services/gateway_ingest/normalize.py — 순수 함수 (B graft: 어댑터별 공개 함수가 아니라 전략 내부 헬퍼)
def parse_opcua_node(doc: dict) -> dict:
    raise NotImplementedError  # TODO: Node dict 추출 + 필수키 존재 확인, 실패 시 NormalizeError

def map_status_code(code: object) -> QualityWire:
    raise NotImplementedError  # TODO: "Good"->GOOD, "Bad"->BAD, "Uncertain"->UNCERTAIN, 그 외->UNCERTAIN+counter

def coerce_gateway_value(value: object, data_type_hint: str | None = None) -> float | int | str | bool:
    raise NotImplementedError  # TODO: None이면 NormalizeError; bool/int/float/str 그대로 (TelemetryPoint _VALUE_TYPES와 동일)

def parse_source_timestamp(raw_ts: object, fallback_ms: int) -> int:
    raise NotImplementedError  # TODO: RFC3339/ISO8601 밀리초 파싱 -> epoch-ms int; 실패 시 fallback + skewed 카운터
```

```python
# app/services/gateway_ingest/ingress_service.py — 단일 소유자 deep module
from collections import OrderedDict

class SourceAdapter(Protocol):  # DIP: composition은 이것만 의존
    async def start(self) -> None:
        raise NotImplementedError
    async def stop(self) -> None:
        raise NotImplementedError

class GatewayIngressService:
    """queue + normalize dispatch + seq + dedup + publish의 단일 소유자. pump가 유일한 writer."""

    DEDUP_CAP = 200_000  # ingest.py:44 _DEDUP_CAP 미러 (설정으로 오버라이드 가능, fail-fast >0)

    def __init__(self, *, publish, epoch_base: int, config, queue_maxsize: int) -> None:
        raise NotImplementedError
        # TODO: self._queue = asyncio.Queue(maxsize)
        #   self._publish = publish (== RelayComposition._ingest_point, awaitable tolerable)
        #   self._epoch_base = epoch_base (MockProvider boot_id 시맨틱 그대로)
        #   self._seq: dict[tuple[str,str], int] = {}
        #   self._seen: OrderedDict[GatewayMessageId, None] = OrderedDict()
        #   self._lock = asyncio.Lock() (seq+seen 원자 갱신용 — pump 단일 writer지만 submit 경로와 공유 대비)
        #   counters: submitted/dropped_full/dropped_invalid/dedup_hit/skewed

    async def start(self) -> None:
        raise NotImplementedError  # TODO: self._task = create_task(self._pump())

    async def stop(self) -> None:
        raise NotImplementedError  # TODO: task cancel + await; 잔여 큐는 TransportService bounded drain에 맡기고 버리지 않음

    async def submit(self, raw: RawGatewayMessage) -> None:
        raise NotImplementedError
        # TODO pseudocode:
        # try: self._queue.put_nowait(raw); self._submitted += 1
        # except asyncio.QueueFull: self._dropped_full += 1; raise BackpressureFull

    async def _pump(self) -> None:
        raise NotImplementedError
        # TODO pseudocode (유일한 TelemetryPoint 생성 경로):
        # while running:
        #   raw = await self._queue.get()
        #   try: reading = get_dialect(raw.dialect).normalize(raw)
        #   except GatewayError: self._dropped_invalid += 1; continue
        #   key = (reading.equipment_id, reading.signal_id)
        #   async with self._lock:
        #     seq = self._seq.get(key, -1) + 1; self._seq[key] = seq
        #     mid = GatewayMessageId(f"{eid}|{sid}|{self._epoch_base}|{seq}")
        #     if mid in self._seen: self._dedup_hit += 1; continue
        #     self._seen[mid] = None
        #     while len(self._seen) > CAP: self._seen.popitem(last=False)
        #   point = TelemetryPoint(stream=StreamId(eid, sid), equipment_type=...,
        #     event_time=reading.event_time_ms, seq=seq, message_id=mid,
        #     value=reading.value, unit=reading.unit,
        #     quality=Quality(reading.quality), source="gateway")
        #   res = self._publish(point)
        #   if isawaitable(res): await res
        #   # publish()는 TransportService.publish처럼 never-raise여야 함 — 예외 시 카운트 후 계속
```

```python
# app/services/gateway_ingest/adapters.py — framing 전용 thin 어댑터
class KafkaIngestAdapter:
    """confluent-kafka 또는 aiokafka 중 택1 (인터페이스는 동일). partition 직접 할당."""
    def __init__(self, ingress: GatewayIngressService, consumer, routes: KafkaRoutes) -> None:
        raise NotImplementedError
    async def start(self) -> None:
        raise NotImplementedError  # TODO: assign(partitions) 후 poll loop task 시작 (subscribe 사용 금지)
    async def stop(self) -> None:
        raise NotImplementedError  # TODO: task cancel, consumer.commit_sync() 시도, close()

class MqttIngestAdapter:
    """paho-mqtt v5 또는 gmqtt 중 택1. fab/# 구독, QoS 1."""
    def __init__(self, ingress: GatewayIngressService, client, routes: MqttRoutes) -> None:
        raise NotImplementedError
    async def start(self) -> None:
        raise NotImplementedError  # TODO: fab/# subscribe, on_message -> RawGatewayMessage(dialect from properties UserProperty schema-dialect)
    async def stop(self) -> None:
        raise NotImplementedError  # TODO: unsubscribe + disconnect

class RestIngestAdapter:
    """실제 소켓을 열지 않는 shim. 진짜 HTTP 경계는 gateway_router가 담당하고 여기로 위임한다."""
    def __init__(self, ingress: GatewayIngressService) -> None:
        raise NotImplementedError
    async def start(self) -> None:
        raise NotImplementedError  # TODO: no-op (router가 이미 마운트됨)
    async def stop(self) -> None:
        raise NotImplementedError  # TODO: no-op
    async def handle_post(self, equipment_id: str, body: bytes, dialect_header: str | None) -> None:
        raise NotImplementedError  # TODO: RawGatewayMessage 구성 후 submit(); Full이면 BackpressureFull 상위로 전파
```

```python
# app/services/gateway_ingest/config.py
@dataclass(frozen=True, slots=True)
class KafkaRoutes:
    topic_by_zone: dict[str, str]      # sender-config transports.Kafka.topic 템플릿 렌더 결과 (zone_lower -> topic)
    partitions: list[tuple[str, int]]  # (topic, partition) 직접 할당 목록 — 45개 실측 후 기입, 가정 금지
    record_key_field: str = "equipment_id"
    start_offset: str = "latest"       # earliest가 아니라 latest (요구사항 고정)

@dataclass(frozen=True, slots=True)
class GatewaySettings:
    queue_maxsize: int                 # transport queue_max_depth의 fraction (기본 0.25, 1 이상 fail-fast)
    dedup_cap: int = 200_000
    kafka: KafkaRoutes | None = None
    mqtt_topic_filter: str = "fab/#"
    mqtt_qos: int = 1

def load_gateway_routes(sender_config_path: str) -> GatewaySettings:
    raise NotImplementedError  # TODO: sender-config.yaml 읽기 (transports/dialects/equipment 재사용, 값 하드코딩 금지)
```

### 3. 클래스별 SRP 책임

| 클래스 | 하나의 책임 | 하지 않는 것 |
|---|---|---|
| `RawGatewayMessage` | 전송 framing 운반 (검증 전) | 검증·파싱·시퀀싱 |
| `DialectStrategy` / `OpcuaJsonDialect` | dialect 1종의 필드 매핑 | I/O·seq·dedup·큐 |
| `normalize.py` 함수들 | 순수 강제 변환 (value/시간/quality) | 상태·I/O |
| `GatewayIngressService` | 큐 + pump + seq + dedup + publish의 단일 소유 | 전송 framing·소켓·HTTP 상태코드 |
| `Kafka/Mqtt/RestIngestAdapter` | 각 프로토콜 framing → `RawGatewayMessage` → `submit()` | 정규화·seq·TelemetryPoint 생성 |
| `gateway_router` | HTTP 상태 매핑 (202/400/429) | 정규화·seq |
| `GatewaySettings` | 큐 bound·라우트·cap의 fail-fast 검증 | 소켓·파싱 |

### 4. 주요 의존성 관계

- 고수준 → 저수준이 아니라 추상에 의존한다 (DIP): composition·router·service는 `SourceAdapter` / `DialectStrategy` / `publish: Callable[[TelemetryPoint], ...]`에만 의존한다. kafka/mqtt 라이브러리 구체형은 `adapters.py` 안에 격리된다 (`http_client.py`의 httpx 격리 패턴과 동일).
- `TelemetryPoint`·`StreamId`·`Quality`는 `app/services/telemetry/models.py`를 그대로 재사용한다. gateway 전용 point 타입을 만들지 않는다 (two-ways 금지).
- `TransportService.publish → StreamStore.update → sender flush → build_payload → IngestClient`는 수정 없이 재사용한다. gateway 출력이 generate 출력과 다른 wire를 만들 수 있는 경로는 존재하지 않는다.

```mermaid
classDiagram
    class RelayComposition {
        +startup()
        +shutdown()
        +_ingest_point(point)
    }
    class GatewayIngressService {
        +submit(raw)
        +start()
        +stop()
        -_pump()
        -_seq : dict
        -_seen : OrderedDict
    }
    class SourceAdapter {
        <<protocol>>
        +start()
        +stop()
    }
    class KafkaIngestAdapter
    class MqttIngestAdapter
    class RestIngestAdapter
    class DialectStrategy {
        <<protocol>>
        +normalize(raw)
    }
    class OpcuaJsonDialect
    class RawGatewayMessage
    class NormalizedReading
    class TelemetryPoint
    class TransportService {
        +publish(point)
    }
    RelayComposition --> GatewayIngressService : owns
    RelayComposition --> SourceAdapter : starts/stops
    KafkaIngestAdapter ..|> SourceAdapter
    MqttIngestAdapter ..|> SourceAdapter
    RestIngestAdapter ..|> SourceAdapter
    SourceAdapter --> GatewayIngressService : submit()
    GatewayIngressService --> DialectStrategy : dispatches
    OpcuaJsonDialect ..|> DialectStrategy
    DialectStrategy --> NormalizedReading : returns
    GatewayIngressService --> TelemetryPoint : mints (seq+boot_id)
    GatewayIngressService --> TransportService : publish via _ingest_point
```

### 5. 전체 데이터 흐름

```mermaid
flowchart LR
    K[Kafka record<br/>topic/key/headers] --> A1[KafkaIngestAdapter<br/>framing only]
    M[MQTT PUBLISH<br/>topic/properties] --> A2[MqttIngestAdapter<br/>framing only]
    R[REST POST /api/v1/telemetry/{id}<br/>body + X-Schema-Dialect] --> A3[gateway_router + RestIngestAdapter<br/>status mapping]
    A1 --> Q[GatewayIngressService queue<br/>bounded asyncio.Queue]
    A2 --> Q
    A3 --> Q
    Q --> P[pump: normalize → seq → dedup → TelemetryPoint]
    P --> S[RelayComposition._ingest_point<br/>latest + events + publish]
    S --> T[TransportService.publish<br/>StreamStore coalescing]
    T --> F[sender flush<br/>split_batches + build_envelope]
    F --> I[POST /api/ingest<br/>Isaac IngestStore]
```

입력 3종은 `RawGatewayMessage`로 수렴하고, 출력은 기존 단일 sink로 수렴한다. `batcher.py::to_wire_message`·`http_client.py::build_envelope`는 손대지 않는다.

### 6. Kafka / MQTT / REST 어댑터 설계

#### Kafka — `KafkaIngestAdapter`

- `sender-config.yaml:70-79` 원문: `topic: fab.telemetry.{zone_lower}`, `record_key: {equipment_id}`, headers `content-type` + `schema-dialect`. 이 문자열을 코드에 하드코딩하지 않고 `load_gateway_routes()` 렌더 결과로 주입한다.
- 15 topic / 45 partition: `sender-config.yaml` equipment 블록의 zone 집합에서 topic 목록을 도출하고, 브로커의 실제 partition 수를 조회한 뒤 `(topic, partition)` 45개 목록을 명시적으로 `assign()`한다. `subscribe()` + 자동 rebalance에 의존하지 않는다. `enable_auto_commit=false`, `enable_auto_topic_creation=false`, `auto.offset.reset=latest`를 클라이언트 설정으로 강제한다 (요구사항: 초기 위치 latest, 자동 생성 방지, 직접 할당).
- record 처리: `key` → `equipment_id_hint`, `headers["schema-dialect"]` → dialect (없으면 기본 `opcua_json`이 아니라 `DialectUnsupported` + 카운터 — 침묵 기본값은 계약 위반을 숨긴다), `value` 바이트 → `payload`. `MessageId`·`EquipmentId` 등 body 필드는 절대 신뢰하지 않고 `normalize`에서 재검증한다.
- 오류/재연결: poll 예외는 카운트 후 지수 백오프 재시도. `submit()`이 `BackpressureFull`이면 `pause(partitions)` 후 low-watermark 이하로 drain되면 `resume()`. 커밋은 `submit()` 성공(큐 수락) 이후에만 수행한다 (at-least-once; 중복은 ingress dedup + Isaac dedup이 흡수).
- 라이브러리: `confluent-kafka` 또는 `aiokafka` 중 하나. 어댑터 생성자 뒤에 숨기므로 교체가 composition에 영향을 주지 않는다. 본 설계는 라이브러리를 지정하지 않는다 (OPEN).

#### MQTT — `MqttIngestAdapter`

- 원문: `topic: fab/{zone}/{equipment_type}/{equipment_id}/telemetry`, `qos: 1`, `retain: false`, properties `content-type` + `schema-dialect` (`sender-config.yaml:80-87`). `fab/#` 구독 후 토픽 4세그먼트를 파싱한다: `fab / {zone} / {equipment_type} / {equipment_id} / telemetry`. 세그먼트 수 불일치 → `NormalizeError` + 카운트.
- `equipment_id_hint`는 토픽 4번째 세그먼트. body `EquipmentId`와 다르면 `IdMismatch` (정책 §4와 동일).
- dialect는 MQTT5 UserProperty `schema-dialect`에서 취득. paho라면 `Properties.UserProperty` 리스트에서 탐색한다 (`transports.py:166-176` 송신측과 대칭).
- QoS 1이므로 PUBACK은 브로커 수신 확인일 뿐 Isaac 반영이 아니다. 어댑터는 PUBACK 후에도 ingress 큐 수락 전에는 처리 완료로 간주하지 않는다.
- Backpressure: MQTT에는 pause가 없으므로(연결 유지만) `BackpressureFull` 시 drop-oldest 1건 후 `put_nowait` 재시도 + `dropped_oldest` 카운터. StreamStore가 latest-wins coalescing이므로 oldest 드롭은 의미 손실이 최소다. 무한정 블록하지 않는다 (브로커 콜백 스레드 교착 방지).
- 재연결: `clean_session=false` + 고정 client-id + `fab/#` 재구독을 `on_connect`에서 수행. 세션 만료 시 full resync가 아니라 최신부터 수신 (latest 시맨틱 유지).

#### REST — `gateway_router` + `RestIngestAdapter` (8001 in-process)

- 포트 결정: **기존 FastAPI 프로세스(PORT 8001)에 `APIRouter`로 추가한다. 별도 8080 리스너를 만들지 않는다.** 근거: (a) `sender-config.yaml:87-94`의 `POST /api/v1/telemetry/{equipment_id}`는 relay가 *수신해야 할* 인바운드 경로이지 아웃바운드 IngestClient URL이 아니다 — 8080은 요구사항 문서 어디에도 배포 계약으로 확정된 값이 아니라 TODO(endpoints null) 상태의 가정이다. (b) `main.py:20-31` lifespan + `composition.shutdown:462-500` bounded drain을 두벌로 만들면 graceful shutdown이 fork된다. (c) 분리는 필요해지면 라우터를 별도 app에 마운트하는 한 줄로 가능하므로 (DIP), 지금 분리하는 것은 되돌리기 비싼 결정이다.
- 라우트: `POST /api/v1/telemetry/{equipment_id}`. body 원문 바이트 + path id + `X-Schema-Dialect` 헤더 → `RestIngestAdapter.handle_post()` → `submit()`.
- 응답: 큐 수락 즉시 `202 Accepted` (송신측 재시도 없음 — 요구사항 — 을 고려해 수신 즉시 응답하고 처리는 pump에 맡긴다). `BackpressureFull` → `429 + Retry-After`. framing/정규화 실패는 pump에서 스킵되므로 REST는 `202`를 반환하되 `dropped_invalid` 카운터로 관측한다 (동기 400으로 바꾸지 않는다 — 송신자가 재시도하지 않으므로 400은 손실과 동일하고, 관측만으로 충분하다). 단, path id가 Isaac regex에 명백히 어긋나면 즉시 `400` (라우터에서 1차 검사 — pump까지 보낼 이유가 없음).
- body 크기 제한: `Content-Length` 상한 (예: 1MB, fail-fast 설정값) 초과 시 `413`. 압축·인증은 본 설계 범위 밖 (OPEN).

### 7. 공통 정규화 구조

- 진입점: `get_dialect(raw.dialect).normalize(raw)` — 어댑터별 `normalize_kafka/mqtt/rest` 공개 함수 3개를 만들지 않는다 (B안 기각 사유: temporal decomposition + leakage). B안의 순수 로직은 `normalize.py` 내부 헬퍼로 graft했다.
- 1단계 `opcua_json`만 지원. 그 외 dialect는 `DialectUnsupported`로 명확히 거부 + 카운트한다 (침묵 스킵 금지).
- 매핑 (요구사항 고정):

| Gateway OPC UA JSON | Canonical | 검증 |
|---|---|---|
| `MessageId` | 무시 (relay가 재생성) | — |
| `EquipmentId` | `equipment_id` | regex `^[A-Z][A-Z0-9_]*_\d{3}$` |
| `EquipmentType` | `equipment_type` | 비어 있지 않은 str |
| `Node.SignalId` | `signal_id` | regex `^[A-Za-z0-9][A-Za-z0-9_-]*$` |
| `Node.Value` | `value` | `None`이면 `NormalizeError` (절대 `null` wire 금지) |
| `Node.EngineeringUnits` | `unit` | `str`, 32자 이하 (초과 시 절단+카운터가 아니라 `NormalizeError` — Isaac `ingest.py:89-93`) |
| `Node.SourceTimestamp` | `event_time_ms` | RFC3339 파싱 실패 시 `received_at_ms` 대체 + `skewed` 카운터 |
| `Node.StatusCode` | `quality` | `Good→GOOD`, `Bad→BAD`, `Uncertain→UNCERTAIN`, 그 외/누락→`UNCERTAIN`+카운터 (`BAD`로 올리지 않음) |

- `NodeId`(`ns=4;s=Tool/...`)는 검증하지 않고 무시한다 (송신측 템플릿 자리일 뿐 수신 계약이 아님).
- ID 충돌 정책 (hint vs body): `equipment_id_hint`가 있고 body `EquipmentId`와 다르면 `IdMismatch`로 해당 메시지를 스킵 + 카운트한다. 어느 한쪽을 우선하지 않는다 (우선 규칙은 데이터 손실 원인이 되므로 OPEN으로 남기고 기본은 거부).
- `event_time`은 `int epoch-ms`로 `TelemetryPoint`에格納된다. 미래 skew는 clamp하지 않고 그대로 전달한다 (Isaac이 `(event_time, sequence)` watermark으로 순서 처리하므로 relay가 시간을 고치면 watermark이 깨진다) + `skewed_future` 카운터로 관측한다.

### 8. Sequence 및 중복 처리 방식

- 기존 규칙 재사용: `MockProvider._emit`은 per-stream `seq 0..`, `message_id equip|signal|boot_id|seq`, `boot_id = epoch`다. gateway도 **동일 규칙**을 따른다. Gateway sequence가 페이로드에 있어도 (`SEQ`/`sequence` 필드 — vendor dialect 전용) 신뢰하지 않고 무시한다.
- `epoch_base`는 `_read_or_init_epoch()` 결과(`composition.startup:382`의 `self._epoch`)를 그대로 주입한다. gateway 전용 epoch 파일을 만들지 않는다 (hand-synced list 금지 — epoch 생성 로직을 두벌로 만들면 monotonic guard가 fork된다).
- 재시작 후 충돌 방지: 부팅마다 epoch가 새로 민팅되고 seq는 0부터 다시 시작하므로 `(boot_id, stream, seq)`는 전역 유일하다. Isaac의 `message_id` 200k LRU + per-stream watermark이 재시작 후 신선 데이터를 중복으로 오인하지 않는 것은 기존 generate 경로와 동일한 수학적 보장이다.
- 동시 입력: pump가 유일한 writer이므로 `seq+seen` 갱신에 경쟁이 없다. `asyncio.Lock`은 방어용으로만 유지한다 (pump 단일 writer 불변식을 깨는 미래 변경에 대한 fail-safe).
- `message_id` 중복 제거 위치: **relay ingress 1차** (`OrderedDict` LRU, cap 200k — Isaac `ingest.py:44` 미러) + **Isaac IngestStore 2차** (방어선). relay cap은 설정 가능(`dedup_cap`, fail-fast `>0`)하지만 기본 200k를 권장한다.
- 메모리 bound: `_seq`는 stream 수 × 8바이트 수준 (장비×signal 카디널리티 — 무한 증가 아님). `_seen`은 cap으로 hard bound. 무한 증가 구조는 없다.

### 9. Backpressure 설계

- 단일 bounded `asyncio.Queue(maxsize=K)`. `K = floor(transport queue_max_depth × gateway_queue_fraction)`, 기본 fraction 0.25 (`queue_max_depth` 300000 → K 75000). fraction은 `0 < f ≤ 1` fail-fast. gateway가 StreamStore headroom을 고갈시킬 수 없는 구조다.
- `submit()`은 `put_nowait`만 사용한다 (블로킹 put 금지 — 어댑터 콜백 스레드 교착 방지).
- 어댑터별 매핑:

| 어댑터 | Full 시 동작 | 이유 |
|---|---|---|
| REST | `429 + Retry-After` | HTTP 의미 그대로 전파. 송신 재시도 없음이 명시되어 있으나 429는 shed 신호로 표준이다 |
| Kafka | `pause(partitions)` → low-watermark에서 `resume()` | at-least-once 유지. drop은 redelivery 계약 위반이다 |
| MQTT | drop-oldest 1건 + `dropped_oldest` 카운터 | QoS1에 pause가 없고, StreamStore가 latest-wins이므로 oldest 손실이 최소다 |

- 관측: `submitted / dropped_full / dropped_oldest / dropped_invalid / dedup_hit / skewed`를 composition snapshot에 합류시킨다 (`telemetry_stats` 확장 — 기존 키는 유지). 처리량·큐 적체는 기존 `transport.stats()` (`generated/sent/failed/queue_depth/tps/p95`)와 함께 본다.
- graceful shutdown: 어댑터 `stop()` → ingress `stop()` (pump cancel) → 기존 `TransportService.__aexit__` bounded drain 순. gateway 잔여 큐는 버리지 않고 transport drain에 맡긴다. drain 타임아웃(`drain_s` 5s) 내 미전송분은 기존 manifest(`drained/dropped`)에 합산된다.

### 10. Composition 및 실행 모드 분기

- `Settings.data_source: Literal["generate", "gateway"] = "generate"`. `Settings.load()`에서 검증하고, 허용값 외면 기동 단계에서 `RuntimeError`로 명확히 실패한다 (침묵 폴백 금지 — 기존 `config.py:55-94` fail-fast 패턴과 동일).
- `startup()` 분기: generate면 기존 facade + pump loop. gateway면 **facade 생성 금지 + pump loop 생성 금지** + ingress/adapters 시작. `TransportService` 생성·`stack.enter(transport)`·`measurement` 초기화는 분기 외부 (두 모드가 동일 출력 계층 공유).
- 종료: gateway 리소스 정리 → pump/summary cancel → facade stop → transport bounded drain (`composition.shutdown:462-500` 순서에 gateway 정리만 앞에 삽입).
- `pause/resume/flush` 등 기존 제어 평면은 generate 모드 전용으로 유지한다. gateway 모드에서 호출 시 `409 Conflict` + 명시 메시지를 권장한다 (침묵 no-op 금지).

### 11. 설정 파일 관리

- `sender-config.yaml`을 `configs/`에 복사해 사용한다. 복사본이 정본이 아니라 **읽기 전용 참조본**임을 주석으로 명시한다. 정본 변경 시 복사 + `build_config.py --check` 통과를 배포 전제조건으로 한다.
- topic/path/header 값을 소스 코드에 하드코딩하지 않는다. `load_gateway_routes()`가 `transports`/`dialects`/`equipment` 블록을 읽어 `KafkaRoutes`·`MqttRoutes`·dialect 레지스트리로 변환한다. 렌더 실패 시 기동 fail-fast.
- `configs/gateway.example.yaml`은 구조 예시만 제공하고 실값(특히 `endpoints.bootstrap_servers/broker_url/base_url` — 현재 null TODO)을 포함하지 않는다. 실값 주입은 환경변수 + `Settings` 경유 (기존 `.env` 패턴과 동일).
- `build_config.py` 3개 검증(① 템플릿→메시지 재현 ② 전송설정 일치 ③ event-policies 입력 일치)은 relay CI에서 `sender-config.yaml` 복사본에 대해 그대로 실행한다. relay는 검증을 재구현하지 않고 호출만 한다.

### 12. 예외 처리 및 생명주기

- 어댑터 예외는 어댑터 안에서 격리한다: poll 콜백 예외 → 카운트 + 백오프 재시도, pump로 전파하지 않는다. pump 예외 (`normalize` 실패) → `dropped_invalid` + 계속. `publish` 예외 → 카운트 + 계속 (generate pump의 `except: log.exception; continue` 패턴과 동일).
- poison message는 큐에 남기지 않는다 (normalize 실패는 즉시 스킵 — 재시도해도 성공하지 않으므로 redelivery 루프 방지).
- Kafka 커밋은 `submit()` 수락 후에만. MQTT는 ingress 수락 전 PUBACK 완료로 간주하지 않는다 (중복 수신 가능 — dedup이 흡수).
- 종료 순서를 어기면 데이터 손실이 발생하므로 `stop()`은 `start()` 역순으로 고정한다: adapters → ingress pump → facade → transport drain.

### 13. 테스트 전략

기존 `pytest.ini` (`testpaths = tests`, `-ra -q`)와 기존 네이밍·비동기 패턴을 따른다. 신규 프레임워크 없음.

1. **정규화 단위 테스트** (`tests/test_gateway_normalize.py`): opcua_json 실물 1건 → `NormalizedReading` 관통. `StatusCode` 변형 (Good/Bad/Uncertain/누락/오타) × `Value` null × ID regex 위반 × hint/body 불일치 케이스. 외부 브로커 불필요.
2. **seq/dedup 단위 테스트** (`tests/test_gateway_ingress_seq.py`): fake publish sink로 per-stream seq 증가, `message_id` 형식, 재시작 epoch 변경 시 id-space 분리, 200k cap 초과 시 oldest evict, 중복 `RawGatewayMessage` 2회 submit 시 publish 1회.
3. **backpressure 테스트** (`tests/test_gateway_backpressure.py`): `queue_maxsize=1`에서 `submit()` 2회 → 2회째 `BackpressureFull`. REST 매핑 429, Kafka pause 호출, MQTT drop-oldest를 fake adapter로 검증.
4. **composition 분기 테스트** (`tests/test_gateway_composition.py`): `DATA_SOURCE` 오값 → 기동 실패. `gateway` 모드에서 facade 미생성 + pump 미생성 + TransportService 생성 확인. `generate` 모드에서 gateway 객체 미생성 확인.
5. **계약 테스트** (`tests/test_gateway_ingest_contract.py`): gateway 관통 샘플 1건을 `batcher.to_wire_message` → `http_client.build_payload` → `ingest.validate_ingest_envelope`에 통과시킨다. Isaac `ingest.py`를 직접 import해 검증하므로 계약 drift를 테스트가 잡는다.
6. **설정 테스트**: `sender-config.yaml` 복사본 + `build_config.py --check` 실행 결과를 CI 로그로 보관. topic/path/header 하드코딩이 생기면 이 테스트가 실패하도록, 렌더 값과 코드 상수를 대조한다.

### 14. 변경 대상 파일 및 신규 파일 목록

**변경 (3개, 최소):**

| 파일 | 변경 내용 | 변경 가능 범위 |
|---|---|---|
| `app/core/config.py` | `Settings.data_source` + `GatewaySettings` 포워딩, fail-fast 검증 | 필드 추가 + load 검증만. 기존 필드·anchor 로직 수정 금지 |
| `app/composition.py` | `DATA_SOURCE` 분기, ingress/adapters 생명주기, snapshot에 gateway 카운터 합류 | `_ingest_point`·`_pump_loop`·`shutdown` 순서 수정 금지. 삽입만 허용 |
| `main.py` | `gateway_router` 1줄 등록 | lifespan 수정 금지 |

**신규 (1 패키지 + 1 예시 설정 + 3 테스트):**

| 파일 | 내용 |
|---|---|
| `app/services/gateway_ingest/__init__.py` | 공개 re-export |
| `app/services/gateway_ingest/types.py` | `RawGatewayMessage`, `NormalizedReading`, 에러 타입 |
| `app/services/gateway_ingest/dialects.py` | `DialectStrategy`, `OpcuaJsonDialect`, 레지스트리 |
| `app/services/gateway_ingest/normalize.py` | 순수 헬퍼 (B graft) |
| `app/services/gateway_ingest/ingress_service.py` | `GatewayIngressService`, `SourceAdapter` |
| `app/services/gateway_ingest/adapters.py` | 3 어댑터 thin 구현 |
| `app/services/gateway_ingest/config.py` | `GatewaySettings`, `load_gateway_routes()` |
| `app/services/gateway_ingest/router.py` | `POST /api/v1/telemetry/{equipment_id}` |
| `configs/gateway.example.yaml` | 구조 예시 (실값 없음) |
| `tests/test_gateway_*.py` | §13의 6종 |

**변경 금지:**

- `app/services/transport/*` (publish/batcher/envelope/dispatch/StreamStore 전부)
- `app/services/telemetry/*` (`TelemetryPoint`, `MockProvider`, `Scheduler`)
- `app/services/data_generation/*` (`DataGenerationFacade`)
- `D:/vantiq/vantiq-isaacsim/.../ingest.py` (읽기 전용 계약)
- `sender-config.yaml` 정본 (복사본만 참조)

## Synthesis decision

Base는 후보 A(중앙 집중 deep module)다. cross-judge 6개 기준에서 A가 전부 우세했다 (특히 concurrency 5 vs 2, operability 5 vs 2). B는 split ownership / two-ways / temporal decomposition / leakage / hand-synced-list 5개 red-flag에 걸렸다: seq와 dedup이 서로 다른 락을 가진 별도 서비스로 분리되어 check-then-act가 원자성을 잃고, 어댑터 N개가 `_ingest_point`에 직접 fan-out되어 `_last_seq` 레이스와 무한 증식을 만들며, 별도 8080 리스너가 lifespan·drain을 fork한다.

B에서 graft한 것은 2개뿐이다: (1) `normalize_*` 순수 로직을 A의 `DialectStrategy` 내부 private 헬퍼로 흡수 (인터페이스는 A 유지, 테스트 용이성은 B 수준으로), (2) 어댑터별 압력 신호를 중앙 큐 메트릭의 라벨 카운터로 흡수 (별도 정책이 아니라 관측 강화).

기각한 것: 분산 ingress (직접 `_ingest_point` fan-out), 이중락 seq/dedup + dedup-before-seq 순서, 공개 `normalize_kafka/mqtt/rest` 표면, 8080 분리 리스너. 어느 것도 타협이 아니라 구조적 결함이므로 graft하지 않았다.

## Tradeoffs accepted

- 중앙 큐 단일 bound를 kabul하고 어댑터별 독립 스케일링을 포기한다. 그 대가로 seq/dedup의 단일 소유자와 전역 backpressure를 얻는다.
- REST를 8001 in-process로 두고 장애 격리를 포기한다. 그 대가로 단일 lifespan·단일 drain·단일 배포 계약을 얻는다. 격리가 필요해지면 라우터 마운트 위치만 바꾸면 된다.
- `StatusCode` 미지값을 `UNCERTAIN`으로 내리고 `BAD`로 올리지 않는다. 그 대가로 오탐 경보를 막고, 대신 카운터로 관측한다.
- hint/body 불일치를 거부한다 (어느 한쪽 우선이 아님). 그 대가로 약간의 손실을 감수하고, 오귀인(misattribution)을 원천 차단한다.
- 미래 `event_time`을 clamp하지 않는다. 그 대가로 Isaac watermark 순서에 맡기고, skew는 카운터로만 본다.

## Alternatives considered

- **B안 (pipeline-per-protocol, 분산)**: 인터페이스가 넓다 (`normalize_*` 3개 + 공유 서비스 2개 + 직접 sink). 호출자는 전송·wire 상세를 알아야 하고, 복잡도는 호출자에게 남아 있다. 반면 A안은 `submit(raw)` 하나로 복잡도를 callee에 숨긴다. B안이 진 이유(어댑터별 독립 압력)는 중앙 큐 라벨 카운터로 흡수 가능하므로 B의 분산 토폴로지는 불필요하다.
- **8080 분리 리스너안**: 호출자(운영자)에게 두 번째 포트·헬스체크·TLS 종료를 노출한다. 숨기는 복잡도보다 노출하는 복잡도가 크므로 기각했다. `sender-config.yaml`의 REST path는 인바운드 경로 계약이지 포트 계약이 아니다.
- **vendor dialect 동시 지원안** (5종 전부): 1단계에서 `opcua_json` 외 4종을 열면 `SEQ`/`sequence` 신뢰 여부, `SIMULATED` quality 매핑, `DCP` 시간 체계 등 미확정 계약이 한꺼번에 들어온다. `DialectStrategy` 레지스트리가 OCP 포인트로 이미 열려 있으므로, 1단계는 1종으로 닫고 dialect 추가를 확장으로 남긴다.

## Open questions and risks

- [OPEN] Kafka/MQTT 클라이언트 라이브러리 선택 (confluent-kafka vs aiokafka, paho-mqtt v5 vs gmqtt). 어댑터 생성자 뒤에 숨으므로 지금 결정하지 않는다. 결정 기준: `assign()` 직접 할당 + `pause/resume` 지원 여부.
- [OPEN] REST 인바운드 인증 (mTLS / bearer / dev 무인증). 라우터는 현재 클러스터 내 신뢰를 가정한다. 비-dev 사용 전 결정 필요.
- [OPEN] `gateway_queue_fraction` (기본 0.25) + `dedup_cap` (기본 200k) 수치. 300k StreamStore / 30s TTL / 500-msg envelope flush 대비 부하 시험으로 확정한다.
- [OPEN] hint/body 불일치 시 거부 외 대안 (hint 우선 / body 우선 / quarantine 큐). 기본은 거부이며 변경 시 데이터 오귀인 리스크를 문서화한다.
- [OPEN] 멀티 레플리카 배포 시 per-process seq fork. 단일 프로세스가 전제이며, 확장 시 `equipment_id` sticky partition 또는 single-active ingress가 필요하다.
- [RISK] 가장 위험한 부분은 **45개 partition 직접 할당 목록의 실측 누락**이다. 동일 분배 가정 없이 브로커에서 실제 partition 수를 조회해 `(topic, partition)` 목록을 확정하기 전에는 Kafka 어댑터를 구현하지 않는다.

## Next implementation step

`app/services/gateway_ingest/types.py` + `dialects.py::OpcuaJsonDialect.normalize`를 먼저 쓰고, §13-1·13-5 계약 테스트를 통과시키는 것이다. 브로커·소켓 없이 gateway 관통 1건이 Isaac validator를 통과하면 스케치가 살아 있음이 증명된다.

---

### NEXT STAGE HANDOFF

- 실제 구조: `main.py` lifespan → `get_composition().startup()` → `Settings.load()` fail-fast → `TransportService` (분기 밖) + `DATA_SOURCE` 분기 (generate: facade+pump / gateway: ingress+adapters). 출력은 항상 `RelayComposition._ingest_point(composition.py:503)` → `TransportService.publish(transport_service.py:95)` → `StreamStore(message_queue.py:43)` → `flush→split_batches(batcher.py:96)→build_payload(http_client.py:78)→POST /api/ingest`.
- 재사용할 클래스·함수: `TelemetryPoint/StreamId/Quality(telemetry/models.py)`, `_read_or_init_epoch(composition.py:150)`, `_ingest_point(composition.py:503)`, `TransportService.publish/snapshot/flush/shutdown_manifest`, `to_wire_message/split_batches(batcher.py)`, `build_envelope/build_payload/map_status(http_client.py)`, `validate_ingest_envelope(ingest.py:108)`.
- 새로 추가할 모듈 후보: `app/services/gateway_ingest/` 8개 파일 (§1·§14 목록). 다른 위치에 gateway 코드 없음.
- 기존 코드 변경 가능 범위: `config.py` (필드+검증 추가만), `composition.py` (분기+생명주기 삽입만, `_ingest_point`/pump/shutdown 순서 수정 금지), `main.py` (라우터 1줄). `transport/*`, `telemetry/*`, `data_generation/*`, `ingest.py`, `sender-config.yaml` 정본은 변경 금지.
- 확인된 계약: Isaac envelope·regex·quality·sequence·500 cap (`ingest.py` 원문), 송신 transports 템플릿 (`sender-config.yaml:69-94`), `build_config.py` 3검증 (메시지 재현/전송설정/정책입력), `message_id equip|signal|boot_id|seq` + epoch monotonic guard.
- 미확정 사항: 클라이언트 라이브러리, REST 인증, 큐 fraction·dedup cap 수치, hint/body 충돌 정책 대안, 멀티 레플리카 seq, 45 partition 실측 목록 (구현 전 필수).
- 구현 시 가장 위험한 부분: partition 직접 할당 목록을 실측 없이 가정하는 것. 브로커 조회로 45개 `(topic, partition)`을 확정하기 전에는 Kafka 코드를 쓰지 않는다.
