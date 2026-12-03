# 02 — Architecture Design: PostgreSQL + Cassandra 이중 Backend

작성일: 2026-12-03. 코드 수정 없음. 설계 문서다.
근거: `00-context.md`, `01-codebase-audit.md`, 실제 코드.

## 1. Synthesis decision (채택안과 합성 근거)

기저(base): **후보 A — 서비스 레벨 seam, backend 전체 미러**.
`StorageService` 최소 Protocol을 `PostgresService` 공개 API에서 1:1로 도출하고,
`app/services/postgres/*` 는 손대지 않은 채 `app/services/cassandra/*` 를
독립 미러로 추가한다. Composition은 선택된 backend 하나만 생성·초기화한다.
`BatchedSaver`/`ShardedSaver` 는 Protocol에만 의존한다.

후보 B (공유 서비스 코어 + 좁은 Repository Protocol)에서 가져온 것:

- Repository 내부는 5-verb 수준으로 좁게 유지한다
  (`persist/fetch/ensure/ping/close` — verify·retry·failure_policy는 절대 내리지 않는다).
- Hot-path CQL은 `execute_async` + Future 브리징으로 multiplex한다
  (query당 `to_thread` 가 아니다. 관리 DDL/connect/shutdown만 executor).
- Dedup fast-path: `sel_dedup` 점조회로 이미 청구된 message는 LWT를 생략한다.
- 드라이버 `RetryPolicy` 는 Fallthrough (재시도 소유권은 서비스 1곳).
- `cassandra-driver` 는 optional extra (`pip install .[cassandra]`), hard 의존 금지.
- 전역 유일성 약화는 표로 명시한다 (조용히 약화 금지).

후보 B 전체를 기저로 삼지 않은 이유:

- B는 기존 `postgres/*` 코드를 Protocol 뒤로 이동(MOVE)해야 하며,
  이는 "기존 PostgreSQL 구현 유지 / 리팩터링 금지" 요구와 충돌한다.
- 공유 서비스가 Repository에 `save/load/save_and_load` 급 동사를 그대로 노출하면
  pass-through 레이어가 되어 red flag (shallow module, pass-through method)에 걸린다.
  5-verb로 좁혀도 그 narrowness를 지키는 것은 규율에 의존하며,
  A는 디렉터리 분리 자체가 그 규율을 강제한다 (cross-import가 리뷰에서 바로 보인다).
- PG↔CQL은 질의 언어·일관성 모델·드라이버가 전부 disjoint하다.
  공유 오케스트레이션이 감추는 것보다 드러내는 차이가 크므로,
  이 쌍에는 서비스-레벨 분리가 interface depth에서 이긴다.

Red-flag 스크리닝 결과:

- shallow module: A의 `StorageService` 는 10-멤버 Protocol이지만
  뒤에 verify·retry·lifecycle 전체를 숨기므로 deep하다. B식 1:1 repository 미러는 거부한다.
- information leakage: CQL 텍스트·`%s`·LWT·executor·driver 예외는 `cassandra/*` 내부에 가둔다.
  `TelemetryPoint` 만 seam을 넘는다.
- temporal decomposition: save→load→compare→forward-decide 순서는
  각 backend 서비스의 `save_and_load` 하나에 산다. 두 backend에 중복 구현되지만
  공유 유틸로 묶지 않는다 (묶는 순간 PG 가정이 CQL로 샌다).
- pass-through: factory 외에 `if backend ==` 분기를 두지 않는다.
- split ownership: verify 카운트(`stored`), read-back 비교, failure_policy 결정은
  각 서비스가 소유한다. Repository는 ack/row만 보고한다.
- two ways: canonical import는 `StorageService` + factory뿐이다.
  `postgres.*` / `cassandra.*` 내부는 factory가 아니면 import하지 않는다.
- importable internals: backend 패키지 내부는 factory 소유의 construction detail로 취급한다.
- hand-synced list: prepared statement 목록은 각 client가 1곳에서 소유하고 파생 사용한다.

## 2. 최종 클래스 구조

```python
# app/services/storage_protocol.py  (NEW, 유일한 공통 추상화)
@dataclass(frozen=True, slots=True)
class SaveResult:
    batch_id: str
    requested: int
    stored: int   # write-ACK 수. COUNT(*) 재조회가 아니다

class StorageService(Protocol):
    def __init__(self, config_path=None, *, config=None,
                 client_factory=None, admin_factory=None) -> None: ...
    @property
    def is_initialized(self) -> bool: ...
    @property
    def allow_forward_without_db(self) -> bool: ...  # default False (fail-closed)
    @property
    def max_batch_size(self) -> int: ...
    async def initialize(self) -> dict: ...            # not implemented
    def prepare_rows(self, records, batch_id) -> list: ...  # 순수 CPU, await 없음
    async def persist_rows(self, rows, batch_id) -> SaveResult: ...  # not implemented
    async def save(self, records, batch_id=None, raw_payloads=None) -> SaveResult: ...
    async def load(self, batch_id, *, limit=None) -> list: ...  # list[TelemetryPoint]
    async def save_and_load(self, records, batch_id=None, raw_payloads=None) -> list: ...
    async def health_check(self) -> dict: ...
    async def close(self) -> None: ...                  # idempotent
```

`StorageService` 는 `PostgresService` 공개 API와 1:1이다.
`SaveResult` 는 현재 `telemetry_repository.py` 정의를 그대로 옮긴다
(값 객체이므로 양 backend가 같은 정의를 import한다).

```python
# app/services/cassandra/service.py  (NEW, StorageService를 구조적으로 구현)
class CassandraService:
    def __init__(self, config_path=None, *, config=None,
                 client_factory=None, admin_factory=None): ...
    # 위 StorageService 멤버 전체를 동일 시그니처로 구현. 각 메서드는 not implemented
    # 스캐폴드에서 시작하고, Phase D에서 CQL 로직으로 채운다.
```

```python
# app/services/cassandra/client.py  (NEW)
class CassandraClient:
    def __init__(self, config, session_factory=None) -> None: ...
    async def connect(self) -> None: ...  # Cluster+Session은 executor에서 생성, prepared 캐시
    async def execute_prepared(self, name, params, *, timeout_s) -> Any: ...
    async def execute_concurrent(self, stmts, *, max_inflight) -> list[bool]: ...
    async def close(self) -> None: ...    # drain 후 executor에서 shutdown, idempotent

# app/services/cassandra/repository.py  (NEW, CQL만 앎)
class CassandraTelemetryRepository:
    def __init__(self, client: CassandraClient) -> None: ...
    def prepare_rows(self, records, batch_id, raw_payloads=None) -> list[CassandraRow]: ...
    async def persist_rows(self, rows, batch_id) -> SaveResult: ...
    async def load(self, batch_id, *, limit=None) -> list: ...

# app/services/cassandra/schema_manager.py  (NEW)
class CassandraSchemaManager:
    def __init__(self, client, config) -> None: ...
    async def ensure_all(self) -> dict: ...   # keyspace + table IF NOT EXISTS, idempotent
    async def check(self) -> bool: ...        # system.local probe

# app/services/cassandra/config.py  (NEW)
@dataclass(frozen=True, slots=True)
class CassandraConfig:
    contact_points: tuple[str, ...]
    port: int
    keyspace: str
    local_dc: str
    replication_factor: int
    username: str | None
    password_env: str | None
    request_timeout_s: float
    connect_timeout_s: float
    max_inflight: int
    max_batch_size: int
    allow_forward_without_db: bool
    failure_policy: str          # raise|drop|return_verified (PG와 동일 어휘)
    fetch_page_size: int

# app/services/cassandra/errors.py  (NEW)
class CassandraError(Exception): ...
class CassandraValidationError(CassandraError): ...  # 즉시 raise, 재시도 금지
class CassandraTransientError(CassandraError): ...   # 재시도 대상
class CassandraFatalError(CassandraError): ...       # 재시도 후 failure_policy
def classify(exc: BaseException) -> CassandraError: ...  # client 경계에서만 호출
```

`PostgresService` 는 수정하지 않는다. 타입 검사상 필요하면
`PostgresService` 가 `StorageService` 를 구조적으로 만족한다는 것만 문서로 고정하고,
명시적 상속은 추가하지 않는다 (기존 파일 수정 금지 원칙 우선).

## 3. 디렉터리 및 파일 구성

```text
app/services/
  storage_protocol.py      # NEW: StorageService + SaveResult (유일한 공통 추상화)
  storage_factory.py       # NEW: create_storage_service() — 유일한 DB_BACKEND 분기
  postgres/                # UNTOUCHED
    postgres_service.py
    clients/postgres_client.py
    repositories/telemetry_repository.py
    managers/{connection_manager,database_manager,schema_manager}.py
    config/{config_loader,postgres.json}
    exceptions.py
    batch_saver.py         # saver는 StorageService 의존으로 annotation만 변경 (로직 불변)
    __init__.py            # PostgresService 단일 export 유지
  cassandra/               # NEW mirror. postgres/* 를 import하지 않는다. 역도 금지
    __init__.py            # CassandraService, CassandraConfig, CassandraError만 export
    service.py             # lifecycle + retry + verify 소유
    client.py              # Cluster/Session + prepared + executor 브리지
    repository.py          # CQL + row 변환 소유
    schema_manager.py      # keyspace/table ensure + health probe
    config.py              # env/config 경계 검증
    errors.py              # 예외 분류 경계
```

`saver` (`batch_saver.py`) 는 backend-agnostic으로 둔다.
`__init__(self, pg: PostgresService, ...)` annotation만
`storage: StorageService` 로 바꾸고 호출 본문
(`prepare_rows`→`persist_rows`→`load`→`forward`)은 그대로 둔다.

## 4. Backend 공통 인터페이스

- Canonical import: `StorageService`, `SaveResult` (`storage_protocol.py`),
  `create_storage_service()` (`storage_factory.py`).
- Backend 패키지는 construction detail이다. factory 외의 모듈에서
  `app.services.postgres.*` / `app.services.cassandra.*` 내부를 import하면 리뷰 reject다.
- `prepare_rows` 는 양 backend 모두 순수 CPU + 즉시 raise
  (`SaveValidationError` / `CassandraValidationError`)이며 재시도하지 않는다.
- `persist_rows` / `save` / `load` 는 각 서비스가 retry budget + failure_policy로 감싼다.
  어휘는 PG와 동일 (`raise`/`drop`/`return_verified`, `allow_forward_without_db`).
- `save_and_load` 반환은 검증된 `TelemetryPoint` 리스트뿐이다 (원본 반환 금지).

```python
# app/services/storage_factory.py (NEW)
def create_storage_service() -> StorageService:
    backend = os.environ.get("DB_BACKEND", "postgres").strip().lower()
    if backend == "postgres":
        from app.services.postgres import PostgresService
        return PostgresService(config_path=_postgres_path_or_none())
    if backend == "cassandra":
        from app.services.cassandra import CassandraService
        return CassandraService(config_path=_cassandra_path_or_none())
    raise RuntimeError(f"unknown DB_BACKEND={backend!r} (want postgres|cassandra)")
    # not implemented: _postgres_path_or_none/_cassandra_path_or_none 은
    # Settings(DB_BACKEND, POSTGRES_CONFIG_PATH, CASSANDRA_CONFIG_PATH) 바인딩 후 채운다
```

## 5. Cassandra 테이블 DDL 초안

실제 조회 패턴은 2개뿐이다 (audit 확정).

- Q1: batch 전체 읽기 — `WHERE batch_id = ? ORDER BY batch_index ASC`.
- Q2: message_id 중복/재시도 판정 — `WHERE message_id = ?` 점조회.

```cql
CREATE KEYSPACE IF NOT EXISTS relay
  WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 1}
  AND durable_writes = true;
-- 로컬 단일 노드 개발용 RF=1. 운영 RF 값은 SchemaManager가 아니라 배포 결정이며
-- RF 변경은 keyspace ALTER가 필요한 operator 작업이다 (앱 DDL과 분리).
```

```cql
CREATE TABLE IF NOT EXISTS relay.telemetry_by_batch (
    batch_id       TEXT,
    batch_index    INT,
    equipment_id   TEXT,
    equipment_type TEXT,
    signal_id      TEXT,
    event_time     BIGINT,
    seq            BIGINT,
    message_id     TEXT,
    value_text     TEXT,
    unit           TEXT,
    quality        TEXT,
    source         TEXT,
    payload        TEXT,   -- TelemetryPoint 정본 JSON. JSONB 아님
    PRIMARY KEY ((batch_id), batch_index)
) WITH CLUSTERING ORDER BY (batch_index ASC)
  AND compaction = {'class': 'LeveledCompactionStrategy'}
  AND gc_grace_seconds = 86400;
```

```cql
CREATE TABLE IF NOT EXISTS relay.message_dedup (
    message_id TEXT PRIMARY KEY,
    batch_id   TEXT,
    first_seen TIMESTAMP
) WITH default_time_to_live = 2592000   -- 30일, 아래 미확정 참조
  AND gc_grace_seconds = 86400;
```

`payload` 는 TEXT에 canonical JSON으로 보관하고 애플리케이션이 파싱한다.
수치 조건식을 CQL에서 수행하지 않으므로 (복원은 `_restore_point` 동등 로직이 전담)
서버 측 JSON 연산이 필요 없다.

## 6. Partition / Clustering Key 설계 근거

- `telemetry_by_batch` PARTITION KEY = `(batch_id)`:
  배치 전체가 1개 파티션에 colocate되어 Q1이 단일 파티션 순차 읽기가 된다.
  `batch_id` 는 relay가 발번하는 random 시계열 ID라 핫파티션이 생기지 않는다.
  파티션 폭은 `max_batch_size` 로 상한이 걸리므로 (PG 기본 5000, composition이 saver에 주입)
  CQL 파티션 가이드 (~100MB/10만 셀)를 크게 밑돈다.
- CLUSTERING KEY = `batch_index ASC`:
  forward 순서가 저장 순서와 동일하게 공짜로 보장된다.
  동일 배치 재시도는 동일 셀 덮어쓰기가 되어 LWT 없이 멱등하다.
- `message_id` 를 points PK에 넣지 않은 이유:
  넣으면 1개 배치가 파티션들로 흩어져 Q1이 multi-partition fan-out이 되고
  "저장된 배치 전체를 다시 읽는다"는 verify가 깨진다.
  그래서 dedup은 별도 테이블 1점 조회로 분리한다.
- secondary index / `ALLOW FILTERING` / `COUNT(*)` 사용 금지.
  `load.order_by` 상당 (`batch_index ASC`)은 스키마에 고정하고 config 검증을 둔다.
- compaction: Leveled을 초안으로 둔다. TWCS는 time-series에 유리해 보이지만
  이 테이블의 파티션 키가 random `batch_id` 라 윈도우 benefits가 제한적이고,
  운영 튜닝 여지를 남기기보다 예측 가능한 읽기를 우선한다 (미확정 5 참조).
- `message_dedup` PARTITION KEY = `(message_id)`:
  Q2가 단일 파티션 점조회/조건부 쓰기로 끝나며, TTL로 상한을 둔다.

두 테이블로 나눈 것은 Q1(순서 보장 범위 읽기)과 Q2(전역 점조회)의
파티셔닝 요구가 정반대라서다. 그 외 조회 패턴이 없으므로 제3 테이블은 만들지 않는다.

## 7. Save / Load 흐름

```text
Persist seam (hot-path + generate 공통)
  storage.save(records, bid)
    prepare_rows (CPU): TelemetryPoint 검증 + CassandraRow 조립 + payload JSON 직렬화
    persist_rows (I/O): dedup claim → main insert → ack 집계 → SaveResult
  storage.load(bid)
    SELECT ... WHERE batch_id = ? (단일 파티션, clustering 순서, 드라이버 페이징)
    payload TEXT → TelemetryPoint 복원 (TEXT value 컬럼은 표시 복사본, 정본은 payload)
  save_and_load: save → load → 메모리 비교 → verified만 반환
```

Prepared statement 목록 (client가 1곳에서 소유, hot-path 인라인 CQL 금지):

- `ins_point`: `INSERT INTO telemetry_by_batch (...) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)`
- `claim_dedup`: `INSERT INTO message_dedup (...) VALUES (?,?,?) IF NOT EXISTS`
- `sel_dedup`: `SELECT batch_id FROM message_dedup WHERE message_id = ?`
- `sel_batch`: `SELECT ... FROM telemetry_by_batch WHERE batch_id = ?`
- `ping`: `SELECT release_version FROM system.local`

Hot-path 쓰기는 `execute_concurrent` (prepared + semaphore)이며
무조건 `BATCH` 를 사용하지 않는다. `telemetry_by_batch` 와 `message_dedup` 는
서로 다른 파티션이므로 multi-partition LOGGED BATCH는 코디네이터 페널티만 있고
원자성을 주지 못한다. 단일 파티션 UNLOGGED BATCH도 기본값이 아니며
측정 후에만 선택지로 둔다.

## 8. Verified-forward 검증 알고리즘

PG: `transaction + atomic + count(*)` 원자 검증.
Cassandra: cross-partition 트랜잭션이 없고 `COUNT(*)` 는 풀스캔이라 둘 다 사용 금지.

대체 알고리즘 (fail-closed 유지, `COUNT(*)`·`LIMIT/OFFSET` 없음):

```text
1. persist_rows:
   a. 각 row에 sel_dedup 점조회 (이미 청구됨 → LWT 생략, 신규 → claim_dedup IF NOT EXISTS).
      - claimed (applied=True 또는 이미 자기가 청구): ins_point 실행.
      - 남이 선점 (applied=False): 스킵. requested-stored 차감 사유로 기록.
   b. ins_point ACK 수를 합산 → stored. (write-ACK 카운트이며 COUNT(*) 재조회가 아니다.)
   c. stored != len(rows) 이면 SaveError (PG의 count 불일치와 동일한 분기점).
2. load(bid): 단일 파티션 범위 읽기. 드라이버 페이징은 전송 청킹일 뿐이며,
   limit은 클라이언트 측 상한(min(limit, max_batch_size))으로 적용한다. OFFSET 없음.
3. 메모리 비교: loaded 각 원소의 (batch_index, message_id, payload 동등성)를
   요청 집합과 비교. verified = 실제로 읽힌 행만.
4. save_and_load는 verified 리스트만 반환한다.
   단 1건이라도 어긋나면 failure_policy로 분기한다:
   raise(기본, 그대로 raise) / drop(return []) / return_verified(읽힌 것만 반환).
   원자 배치이므로 부분 성공을 호출자에게 성공으로伪装하지 않는다.
5. BatchedSaver fallback은 PG와 동일:
   _persist_fallback(실제 저장 교집합만 forward) → _forward_or_drop(fail-open 확인).
6. composition _persist_points 예외 시 _postgres_dropped 상당 카운터 증가 후
   allow_forward_without_db=true일 때만 원본 반환, 아니면 [].
```

read-back 자체가 검증이므로 별도 검증 쿼리가 없다.
Load 실패·타임아웃은 PG와 동일하게 `failure_policy` 로 처리한다.

## 9. 멱등성 설계

| 케이스 | PG 보장 | Cassandra 설계 |
|---|---|---|
| 동일 batch 재시도 (같은 batch_id+batch_index+message_id) | `ON CONFLICT DO NOTHING` 흡수 | 강함, 비용 없음: 동일 셀 덮어쓰기라 재실행해도 Q1 길이가 불변 |
| 동일 message_id, 다른 batch_id (redelivery) | 전역 UNIQUE로 거부 | 기본 약화 + opt-in 강화: `claim_dedup IF NOT EXISTS` 승자만 기록. 선점당한 행은 스킵되고 `requested-stored` 로 보고되어 fail-closed verify가 받는다. LWT를 끄면(`dedup_lwt=false`) 동시 경합에서 둘 다 이길 수 있음 — 명시적 약화이며 기본값은 `true` |
| 같은 batch_id+batch_index에 다른 내용 | 호출자 버그 (PG도 count 불일치로 실패) | corruption으로 취급. last-writer-wins 후 `loaded[i].message_id != expected` 를 로그로 남긴다. 조용히 머지하지 않는다 |

전역 `message_id` 유일성 계약을 조용히 약화시키지 않는다.
`SaveResult.stored < requested` 는 dedup-drop과 write-loss를 구분하지 않고
둘 다 verify 실패 경로로 몰아넣으며, health에 `dedup_lwt` 모드를 노출한다.
여러 테이블 원자성은 불가능하므로 문서화한다: dedup 청구와 본문 insert 사이에
crash가 나면 orphan dedup 또는 orphan row가 남을 수 있고,
둘 다 read-back 비교에서 걸러진다 (orphan row는 다음 동일 batch 재시도가 덮어쓴다).

LWT 비용: 첫 등장 message마다 Paxos 1라운드. 재전송은 `sel_dedup` 히트로 LWT를 생략한다.
p99 민감 구간이면 `dedup_lwt=false` + 앱 메모리 bloom 같은 best-effort 경로를
측정 후 선택지로 두되, 기본값은 PG 의미 보존(`true`)이다.

## 10. 비동기 Client 설계

- **Hot-path (persist/fetch): `session.execute_async` + Future 브리징.**
  드라이버 Future의 `add_callbacks` 를 `asyncio.Future` 로 연결해
  수천 in-flight를 loop 스레드 없이 multiplex한다.
  query당 `to_thread` 는 사용하지 않는다 (스레드 수 상한 + backpressure 은닉 때문).
  동시성은 `asyncio.Semaphore(max_inflight)` + `asyncio.gather` 로 바운드한다 (기본 64, env 튜닝).
- **Admin-path (connect/prepare/shutdown/ensure DDL): 전용 단일 executor.**
  드물고 진짜 blocking이므로 loop에서 분리한다.
  `close()` 는 in-flight drain → `session.shutdown()` → `cluster.shutdown()` 순서이며 idempotent다.
- Session/Cluster lifecycle: `connect()` 에서 Cluster 생성 → Session →
  prepared 5종 캐시. `close()` 역순 정리. 이중 close는 no-op.
- Prepared: 전 쿼리 prepared, `%s` 바인딩. `$n` 잔재 금지 (repository 내부에 격리).
- Pool: `Cluster(contact_points, protocol_version=V4, TokenAware+DCAware(local_dc), max_connections_per_host=2, speculative OFF)`.
  Speculative OFF인 이유: tail 정책 소유권이 서비스 retry에 있어야 `failure_policy` 의미가 backend-blind로 유지된다.
- Timeout: `request_timeout_s` (기본 10) + `connect_timeout_s` (기본 5) 분리.
  소켓 옵션과 `asyncio.wait_for` 이중 바운드 중 먼저 터진 쪽이 Transient로 매핑된다.
- Retry: 드라이버 `RetryPolicy` = Fallthrough (드라이버는 재시도 금지).
  서비스 retry 루프가 유일 소유자이며 `SaveValidationError` 상당 즉시 raise 규칙을 그대로 둔다.
- 예외 매핑 (`classify`, client 경계에서만 호출):
  `Unavailable/Timeout/NoHostAvailable/Overloaded/WriteTimeout/ReadTimeout` → Transient.
  `InvalidQuery/Syntax/Unauthorized/AlreadyExists(스키마 외)` → Permanent(→ failure_policy).
  payload 검증 실패는 CQL 이전에 서비스가 Validation으로 raise하므로 드라이버까지 내려가지 않는다.
- Graceful shutdown: saver `drain()` → client in-flight drain → session/cluster shutdown.
  기존 `composition.shutdown()` 순서를 유지한다.

## 11. 환경변수 목록

```text
DB_BACKEND=postgres|cassandra          # 필수. 기본 postgres 동작 유지. 오타·미설정은 startup fail-fast
# --- postgres (FROZEN, 변경 없음) ---
POSTGRES_ENABLED / POSTGRES_CONFIG_PATH / POSTGRES_PASSWORD / POSTGRES_ADMIN_PASSWORD
# --- cassandra (전부 CASSANDRA_ prefix, postgres 선택 시 무시) ---
CASSANDRA_CONTACT_POINTS=127.0.0.1     # comma-separated, cassandra 선택 시 필수
CASSANDRA_PORT=9042
CASSANDRA_KEYSPACE=relay
CASSANDRA_LOCAL_DC=datacenter1
CASSANDRA_USERNAME / CASSANDRA_PASSWORD # optional, both-or-neither
CASSANDRA_REPLICATION_FACTOR=1          # 로컬 단일 노드. 운영 3. RF 변경은 operator 작업
CASSANDRA_REQUEST_TIMEOUT_S=10
CASSANDRA_CONNECT_TIMEOUT_S=5
CASSANDRA_MAX_INFLIGHT=64
CASSANDRA_MAX_BATCH_SIZE=<PG storage.batch_size와 동일 기본값>
CASSANDRA_FETCH_PAGE_SIZE=5000         # PG fetch_batch_size 대응, 전송 청킹 힌트
CASSANDRA_DEDUP_LWT=true               # false는 명시적 약화 (9절)
CASSANDRA_ALLOW_FORWARD_WITHOUT_DB=false # PG allow_forward_without_db와 동일 의미
CASSANDRA_FAILURE_POLICY=raise          # raise|drop|return_verified
CASSANDRA_CONFIG_PATH=                  # optional JSON 경로 (없으면 env만 사용)
```

양쪽 설정을 미리 구성해두면 전환은 `DB_BACKEND` 1변수만 바꾼다.
`CASSANDRA_*` 추가가 postgres 기본값을 바꾸지 않는다.
`DB_BACKEND=cassandra` 인데 contact points가 비면 `initialize()` 에서 loud 실패하며
postgres로 조용히 fallback하지 않는다.

## 12. 기존 코드 수정 범위

1. NEW: `app/services/storage_protocol.py`, `app/services/storage_factory.py`,
   `app/services/cassandra/{__init__,service,client,repository,schema_manager,config,errors}.py`.
2. THIN-EDIT (annotation/생성지, 로직 불변):
   `composition.py` `_init_postgres` → `_init_storage` (`create_storage_service()` 호출,
   선택된 1개만 생성·초기화. 동시 초기화 금지),
   gateway 브랜치 `ShardedSaver(...)` 생성부의 타입을 `StorageService` 로,
   `_persist_points`/`_persisted_publish`/`_ingest_point` annotation 동일 변경,
   `Settings` 에 `DB_BACKEND` + `CASSANDRA_*` 바인딩 추가.
3. THIN-EDIT: `batch_saver.py` 생성자 annotation `PostgresService` → `StorageService`
   (호출 본문 불변: `prepare_rows`→`persist_rows`→`load`→`forward`).
4. OPTIONAL-DEP: `requirements`/`extras` 에 `cassandra-driver` 를 extra로 추가
   (`pip install .[cassandra]`). postgres-only 설치에 드라이버가 딸려오지 않게 한다.
5. UNTOUCHED: `app/services/postgres/*` 전체, `TelemetryPoint`,
   `GatewayIngressService`, `VantiqIngressService` telemetry lane,
   `fab.events` alarm lane (DB-free 동결), saver retry/`failure_policy` 로직,
   PG DDL/pool config.
6. TEST: 기존 PG 테스트 무수정 통과가 전제. 신규 `tests/test_cassandra_*.py` 는
   PG 테스트와 동일한 fake 패턴 (fake session/client 주입) + 실서버 1건은
   `CASSANDRA_INTEGRATION=1` 게이트로 skip-default.

## 13. 위험 요소와 대안 비교

- LWT p99: (a) 청구당 LWT 유지 — PG 의미 보존, paxos 비용. (b) upsert + 앱 bloom best-effort —
  빠르지만 재시작 경계에서 중복 가능. 기본 (a), (b)는 측정 후 선택지.
- Dedup TTL 30일: (a) TTL 유지 — 테이블 상한, 초장기 redelivery는 이중 전달 가능.
  (b) TTL 없음 — 영구 정확, 무한 증가. (c) TTL + cold-archive 조회 — 정확+비용.
  redelivery horizon 실측 전까지 (a).
- Compaction: (a) Leveled (초안) — random 파티션 읽기 예측 가능.
  (b) TWCS — 시간 윈도우 삭제에 유리하나 이 스키마의 파티션 키가 random이라 효과 제한.
  (c) STCS — 쓰기 증폭 낮으나 읽기 증폭. (a) 유지, 운영 지표 후 재결정.
- Driver: (a) `cassandra-driver` + Future 브리징 (초안) — 성숙, sync 래핑 필요.
  (b) async 네이티브 드라이버 — loop 친화적이나 유지보수·호환성 검증 필요.
  프로비저닝된 클러스터 종류 확인 후 확정.
- Consistency: 초안은 `LOCAL_QUORUM` 쓰기/읽기 (단일 노드 RF=1에서는 ONE과 동일 동작,
  다중 노드에서 의미 발생). `ONE`/`QUORUM`/`ALL` 선택은 운영 RF와 함께 결정.
  앱 config에 노출하되 기본은 `LOCAL_QUORUM`.
- BatchStatement: 기본 사용 안 함. 단일 파티션 UNLOGGED조차 측정 전에는 도입 금지.
- 전역 유일성 약화: `dedup_lwt=false` 는 명시적 opt-in 약화이며 health에 노출한다.
  조용한 기본값 변경 금지.

## 14. 구현 순서

1. `storage_protocol.py` + `storage_factory.py` 스캐폴드 (`not implemented` 본문).
   `DB_BACKEND` 필수-var 규칙 동결.
2. `app/services/cassandra/*` 스캐폴드 (위 6파일, DDL 초안을 schema target으로).
   PG 파일 무수정.
3. composition/saver annotation 전환 (로직 불변) + `Settings` 바인딩.
   기존 PG 테스트 전체 통과 확인.
4. `CassandraClient` (connect/prepared/concurrent/close) → `SchemaManager.ensure_all`
   → `Repository.prepare/persist/load` → `Service.save/load/save_and_load` 순으로 채운다.
5. fake 기반 단위 테스트 (PG 패턴 복제) + `CASSANDRA_INTEGRATION=1` 실서버 1건
   (로컬 `cassandra:5.0.4`, `relay-cassandra`, RF=1).
6. hot-path (ShardedSaver) + generate 펌프 + fail-closed/fail-open 매트릭스 검증.
   `fab.events` 무변경 회귀 포함.
7. LWT on/off, `max_inflight`, 페이지 크기 측정 후 기본값 확정.

## 15. 확정하지 않은 사항 (선택지와 판단 근거)

1. Dedup TTL 값: 30일 초안. redelivery horizon 실측 전까지 확정 금지.
2. LWT 기본값: `true` 초안. p99 측정 후 `false` + bloom 대안과 비교.
3. Consistency 레벨: `LOCAL_QUORUM` 초안. 운영 RF와 함께 결정.
4. Compaction: Leveled 초안. TWCS/STCS는 운영 지표 후 재결정.
5. Auth 방식: username/password 초안. mTLS 필요 시 `CASSANDRA_CERT_*` + `ssl_context` 추가 설계 필요.
6. `max_batch_size` 상한: PG값 계승 초안. CQL 파티션 실측 후 상향 여부 결정.
   상향 시 synthetic batch shard로 Q1을 multi-partition fan-out으로 바꾸지 않는다
   (단일 파티션 Q1 원칙 유지, 초과분은 `prepare_rows` 에서 거부).
7. 드라이버 선정: `cassandra-driver` 초안. 클러스터 실체(Cassandra vs Scylla) 확인 후 확정.
