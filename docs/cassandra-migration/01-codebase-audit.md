# 01 — Codebase Audit: PostgreSQL 저장 경로의 실제 동작

작성일: 2026-12-02. 코드 수정 없음. 모든 항목은 실제 코드를 읽고 기록했다.
코드에서 확인하지 못한 사항은 마지막 절에만 둔다.

조사 시점 working tree: tracked 파일 수정 없음 (`git diff --stat` 빈 결과).
Untracked는 `docker/` (Cassandra Compose 전용 추가분) 와 `docs/cassandra-migration/` 뿐이다.
기존 미커밋 변경 사항은 없으므로 보존할 대상도 없다.

## 1. 실제 DB 호출 흐름

### 1.1 전체 흐름

```text
[Gateway kafka/mqtt/rest] ─┐
                           ├─ RawGatewayMessage → GatewayIngressService → TelemetryPoint
[Vantiq kafka/mqtt/rest] ──┘         (vantiq telemetry는 GatewayIngressService를 재사용)
                                      │
                                      ▼
                     RelayComposition._persisted_publish (단건, gateway/vantiq 공용)
                                      │  saver 있음 → ShardedSaver.submit (버퍼만, sync)
                                      │  saver 없음 → _persist_points([point]) 직접 호출
                                      ▼
                     RelayComposition._persist_points (배치 seam, generate 펌프도 여기로)
                                      │  pg is None → 그대로 통과 (legacy)
                                      │  pg 있음 → pg.save_and_load(items)
                                      ▼
                     PostgresService.save_and_load
                                      ├─ save → TelemetryRepository.persist_rows
                                      │         prepare_rows (CPU) + transaction+atomic 내
                                      │         executemany | copy + count(*) 검증
                                      └─ load(batch_id) → WHERE batch_id ORDER BY batch_index
                                                          LIMIT/OFFSET 페이징 → payload에서 복원
                                      │
                                      ▼ (verified points만)
                     RelayComposition._ingest_point
                                      ├─ transport.publish → Batcher → POST /api/ingest
                                      ├─ persistence.submit (현재 NullWriter라 버려짐)
                                      └─ event_service.evaluate → delivery.enqueue (메모리 outbox)
```

vantiq alarm (`fab.events`) 은 위 흐름을 타지 않는다.

```text
fab.events dict → VantiqIngressService.submit_alarm
  → parse_vantiq_alarm → alarm_to_sim_envelope → VantiqEventSender
  → POST /api/events (DB 미경유)
```

### 1.2 initialize 순서 (PostgresService.initialize, 실제 코드 순서)

1. `ConfigLoader.load()` — JSON 파싱 및 타입/범위/식별자/시크릿 검증.
2. `ConnectionManager(_FetchvalClient(admin_factory)).check()` — pool 없이 admin 단발 연결로 `SELECT 1`.
3. `DatabaseManager(admin_factory).ensure_database()` — 존재 확인 후 조건부 생성.
4. `PostgresClient.initialize()` — 서비스 계정 pool 생성 (`asyncpg.create_pool`, lazy import).
5. `SchemaManager(config, client).ensure_all()` — 서비스 pool 위에서 schema/table/index ensure.
6. `ConnectionManager(client).check()` — 서비스 pool 최종 probe.

실패하면 pool을 teardown하고 `initialized=False` 로 둔다.
`save()` / `load()` 를 초기화 전에 호출하면 `PostgresError` 가 발생한다.

### 1.3 hot-path와 generate 모드의 차이 (실제 코드 기준)

- hot-path (gateway/vantiq 단건 스트림):
  `_persisted_publish` 가 `ShardedSaver.submit(point)` 로 버퍼링만 하고 즉시 반환한다.
  `BatchedSaver` 타이머 (100ms) 또는 배치 한도 도달 시 `flush_now()` 가
  `prepare_rows` (`asyncio.to_thread` 로 CPU 오프로드) → `persist_rows` →
  `load(bid)` → 검증된 row만 `forward` (`_ingest_point`) 한다.
  `shards=4` 이며 equipment 해시로 샤딩하므로 장비별 순서는 보장된다.
  (`composition.py` gateway 브랜치에서 `ShardedSaver(self._postgres, self._ingest_point, ...)` 생성.
  이 생성 지점은 gateway 브랜치에만 있다. vantiq 브랜치에는 별도 saver 생성이 없다.
  vantiq telemetry는 `publish=self._persisted_publish` 로 같은 seam을 타므로
  gateway saver가 있으면 공유하고, 없으면 `_persist_points` 단건 경로를 탄다.)
- generate 모드 (펌프 배치):
  `_pump_loop` 가 `facade.tick_produce` → `_persist_points(points)` →
  `pg.save_and_load(items)` 를 직접 호출한다. Saver를 거치지 않는다.
- poison record 격리: 배치 `prepare_rows` 가 `SaveValidationError` 이면
  `_persist_one_by_one` 으로 per-point `save_and_load` 재시도한다.
  그래도 실패하면 `_persist_fallback` (실제 저장된 교집합만 forward) →
  `_forward_or_drop` (fail-open 플래그 확인) 순서다.

## 2. 실제 클래스 및 메서드 관계

### 2.1 PostgresService 공개 메서드 (실제 시그니처)

파일: `app/services/postgres/postgres_service.py`.

```python
PostgresService(config_path=None, *, config=None, client_factory=None, admin_factory=None)
is_initialized -> bool
allow_forward_without_db -> bool          # error_handling 설정값 그대로 노출
max_batch_size -> int                     # storage.batch_size
initialize() -> dict                      # {"database","schema","table","final_check"}
save(records, batch_id=None, raw_payloads=None) -> SaveResult
prepare_rows(records, batch_id) -> list    # 순수 CPU, await 없음
persist_rows(rows, batch_id) -> SaveResult # I/O, retry budget 적용
load(batch_id, *, limit=None) -> list      # TelemetryPoint 리스트
save_and_load(records, batch_id=None, raw_payloads=None) -> list
health_check() -> dict                     # {"status","initialized",...}
close() -> None                            # idempotent
new_batch_id() -> str                      # "13자리 epoch-ms + 12hex" (모듈 함수)
```

반환 타입:

- `SaveResult` (`repositories/telemetry_repository.py`): frozen dataclass,
  `batch_id: str, requested: int, stored: int`.
- `save_and_load` 은 `SaveResult` 가 아니라 검증된 `TelemetryPoint` 리스트를 반환한다.
  `failure_policy` 가 `drop` / `return_verified` 이면 예외 대신 `[]` 를 반환한다
  (원자 배치라 부분 반환은 없다). 기본값 `raise` 는 그대로 raise한다.
- `save` 는 명시적 `batch_id` 를 verbatim 재사용한다.
  DB 재시도는 같은 id를 재사용해야 멱등 조건이 성립한다.
  (`save` 는 id를 1회 생성 후 `_with_retry` 안에서 재사용한다. 시도마다 새 id를 만들지 않는다.)
- `_with_retry` 는 `SaveValidationError` 만 즉시 raise하고,
  나머지 `PostgresError` 는 retry budget 안에서 재시도한다.

### 2.2 PostgresClient 실제 호출 계약

파일: `app/services/postgres/clients/postgres_client.py`.

`PostgresClient(config, pool_factory=None)` 는 asyncpg pool 1개를 소유한다.
`initialize()` / `close()` 는 idempotent하다.

외부에 제공하는 메서드 (repository/manager가 실제로 호출하는 표면):

```python
execute(sql, *args, timeout=None)
fetch(sql, *args, timeout=None)
fetchrow(sql, *args, timeout=None)
fetchval(sql, *args, timeout=None)
executemany(sql, args_list, timeout=None)
copy_records_to_table(table, *, records, columns, schema_name=None, timeout=None)
transaction()  # yield _ConnProxy
```

`_ConnProxy` (transaction 내부 객체) 표면:

```python
execute / fetch / fetchrow / fetchval / executemany / copy_records_to_table  # 동일 시그니처
atomic()  # transaction 블록. 지원하지 않으면 PostgresError를 raise한다
```

동작 보장 (실제 코드):

- 호출 순서: rate-limiter wait → semaphore acquire → pool acquire → statement 실행.
- semaphore와 pool acquire는 같은 `acquire_timeout_seconds` 로 바운드된다.
- per-call timeout이 없으면 `pool.command_timeout_seconds` 를 사용하고,
  바깥에 `+5.0초` 의 `asyncio.wait_for` 가 한 번 더 감싼다.
- 타임아웃 계열은 `QueryTimeoutError`, 슬롯 고갈은 `AcquireTimeoutError`,
  연결 실패는 `PostgresConnectionError` 로 매핑된다.
- pool factory 호출 kwargs (실제 코드): `min_size, max_size, command_timeout,
  timeout, max_queries, max_inactive_connection_lifetime`.
  DSN에는 `sslmode` 만 들어가고 `connect_timeout` 은 DSN에 넣지 않는다
  (asyncpg가 unknown param을 거부하므로 factory의 `timeout` kwarg로 전달한다).

### 2.3 TelemetryRepository 실제 동작

파일: `app/services/postgres/repositories/telemetry_repository.py`.
`__init__(config, client)` — `client: Any` 덕타이핑이다.

- `_insert_sql()` / `_count_sql()` / `_select_sql()` 가 SQL 문자열을 만드는 유일한 곳이다.
- `prepare_rows(records, batch_id, raw_payloads)` — 순수 CPU. worker thread에서 실행 가능하다.
  `TelemetryPoint` 가 아니면 `SaveValidationError`.
  `raw_payloads` 길이가 다르면 `SaveValidationError`.
- `persist_rows(rows, batch_id)` — `client.transaction()` + `tx.atomic()` 안에서
  `strategy == "copy"` 이면 `_save_copy`, 아니면 `_save_executemany` 를 실행한 뒤
  같은 트랜잭션에서 `count(*)` 검증을 한다. 불일치하면 `SaveError`.
- `_save_executemany`: `INSERT ... ON CONFLICT (message_id) DO NOTHING` 을
  `storage.batch_size` 청크로 반복한 뒤 `count(*)` 를 읽는다.
- `_save_copy`: 먼저 `count(*)` 를 읽어 `already == len(rows)` 이면 그대로 반환한다
  (멱등 재시도 fast-path). 그 뒤 `copy_records_to_table(table_name, records, columns,
  schema_name)` 를 호출한다. 테이블명과 스키마는 분리 전달해야 한다
  (dotted `"telemetry.points"` 문자열을 그대로 넘기면 asyncpg가 리터럴 테이블명으로 해석한다).
  unique/duplicate 에러면 `count(*)` 재조회로 수렴한다.
- `save(records, batch_id, raw_payloads)` = `prepare_rows` + `persist_rows` 결합.
- `load(batch_id, limit)` — `_select_sql()` 로 `fetch_batch_size` 단위 페이징
  (`LIMIT/OFFSET`, 배치는 immutable이라는 전제). 복원은 `_restore_point` 가 담당한다.
- `_restore_point`: TEXT `value` 컬럼이 아니라 JSONB `payload` 에서 원형 타입을 복원한다.
  asyncpg Record는 dict도 tuple도 아니므로 `keys()` probe → `payload` 키 조회 →
  없으면 행 전체를 payload로 보는 fallback 순서다.
  `payload` 가 깨졌으면 `LoadError`.
- `message_id` 는 UNIQUE다. `batch_id` / `batch_index` 는 writer 소유 framing 컬럼이다.
- `value` 컬럼은 일부러 TEXT다. `DOUBLE PRECISION` 에 두면 str/bool 포인트 INSERT가
  실패해 배치 전체가 드롭되기 때문이다. 원형 타입은 JSONB `payload` 가 보존한다.
- `store_raw_payload=true` 이고 `raw_payloads` 가 주어지면 원본 gateway payload를
  `payload["raw"]` 로 임베드한다 (별도 JSONB 컬럼 없음).

### 2.4 Manager 실제 동작

- `ConnectionManager(client, config)` — `client.fetchval("SELECT 1")` 만 요구한다.
  이중 바운드 (`per-call timeout` + 바깥 `wait_for`). 실패는 `PostgresConnectionError`.
- `DatabaseManager(config, admin_client_factory)` — 서비스 pool을 절대 사용하지 않는다.
  `SELECT 1 FROM pg_database WHERE datename=$1` 로 존재 확인 후 없으면
  `CREATE DATABASE "x"` (트랜잭션 밖). `duplicate_database` / `already exists` 는
  `exists` 로 수렴한다 (경합 안전). 권한 부족은 `DatabaseCreationError`.
- `SchemaManager(config, client)` — ensure-only DDL. `DROP/ALTER/TRUNCATE/DELETE` 절대 없음.
  `information_schema.schemata/tables/columns` + `pg_indexes` 로 조회 후
  `CREATE SCHEMA/TABLE/INDEX` 만 실행한다. 기존 테이블이 config와 다르면
  `SchemaMismatchError` 로 중단한다. `created_at TIMESTAMPTZ DEFAULT now()` 는
  모듈이 자동 부가한다 (config 컬럼 + managed 1개가 desired shape).

### 2.5 composition 주입 지점 (실제 import/call 그래프)

- 외부 코드가 postgres 패키지에서 import하는 것은 `PostgresService` 하나뿐이다.
  (`app/services/postgres/__init__.py` 가 이것만 export하고, docstring에
  내부 모듈 import 금지를 명시한다.)
- `RelayComposition._init_postgres(settings)`:
  `postgres_enabled` 가 falsy면 `None`. 아니면
  `PostgresService(config_path=settings.postgres_config_path or None)` 생성 후
  `await pg.initialize()`. 이 생성 지점이 전체 의존성 그래프의 루트다.
- `_startup_postgres` 는 `_init_postgres` + 실패 시 teardown
  (transport context + persistence lane 정리 후 raise) 래퍼다. `startup()` 에서
  transport 생성 → `PersistenceLane(NullWriter())` 시작 → `_startup_postgres` 순서다.
- `_persist_points(points)`: `pg is None` 이면 그대로 통과.
  있으면 `await pg.save_and_load(items)`. 예외면 `_postgres_dropped += len(items)`
  후 `pg.allow_forward_without_db` 가 true일 때만 원본 반환, 아니면 `[]`.
- `_persisted_publish(point)`: gateway saver가 있으면 `saver.submit(point)` (sync, 버퍼만).
  없으면 `_persist_points([point])` → `_ingest_point` 직접 호출.
- `_ingest_point(point)`: `_latest` append + `transport.publish` +
  `persistence.submit` (현재 NullWriter) + `event_service.evaluate` →
  `delivery.enqueue`. DB 전송 경로를 우회하지 않는다.
- gateway 브랜치에서만 `ShardedSaver(self._postgres, self._ingest_point,
  shards=4, max_batch=self._postgres.max_batch_size)` 를 생성하고 `start()` 한다.
- `shutdown()` 은 saver `drain()` → `stop()` → persistence stop → delivery drain →
  pump/summary task cancel → facade stop → postgres `close()` →
  transport stack close 순서다.

## 3. 파일별 역할과 수정 후보

| 파일 | 역할 | Cassandra 전환 시 수정 후보 여부 |
|---|---|---|
| `app/composition.py` | 유일한 조립점. saver 생성, seam 3종 소유 | 생성 지점 factory화가 필요하면 수정 후보. 현재는 `PostgresService` 직접 생성 |
| `app/services/postgres/postgres_service.py` | 파사드 + retry + failure_policy + batch_id ksi. `_FetchvalClient` 포함 | Service 레벨 통째 교체 시 절단면. factory 주입은 이미 있음 |
| `app/services/postgres/clients/postgres_client.py` | pool/semaphore/rate-limiter/timeout 소유 | pool 개념 자체가 교체 대상. CQL 세션용 클라이언트로 교체 필요 |
| `app/services/postgres/repositories/telemetry_repository.py` | SQL 3종 + row 빌드/복원 단독 소유 | CQL용 repository 구현이 필요. SQL 하드코딩이라 그대로 재사용 불가 |
| `app/services/postgres/managers/connection_manager.py` | `SELECT 1` probe | CQL 헬스체크 (`system.local` 조회 등)로 교체 필요 |
| `app/services/postgres/managers/database_manager.py` | `pg_database` + `CREATE DATABASE` | keyspace ensure 로직으로 통째 교체 필요 |
| `app/services/postgres/managers/schema_manager.py` | ensure-only DDL + drift 중단 | keyspace/table (CQL, `IF NOT EXISTS`, clustering order) 로직으로 통째 교체 필요 |
| `app/services/postgres/config/config_loader.py` + `config/postgres.json` | 식별자/SQL타입 allowlist 검증 경계 | CQL용 config 스키마가 필요. PG 타입 allowlist는 재사용 불가 |
| `app/services/postgres/exceptions.py` | `PostgresError` 계층 + retry 분류 기준 | CQL 드라이버 예외를 이 계층으로 매핑하는 shim이 없으면 retry 오작동 |
| `app/services/postgres/batch_saver.py` | `prepare_rows`→`persist_rows`→`load`→`forward` hot-path | Service 시그니처가 유지되면 재사용 가능. `allow_forward_without_db` 읽기 위치이기도 함 |
| `app/services/postgres/__init__.py` | `PostgresService` 단일 export | Cassandra용 패키지가 별도면 해당 패키지에서 정의 |
| `app/services/persistence/writers.py` + `lane.py` | side-copy lane. 현재 `NullWriter` 로 dormant | 현재 postgres 경로와 무관. 전환과 직접 관계 없음 |
| `app/services/gateway_ingest/*` | framing + dialect + ingress (정규화) | 저장소와 무관. 수정 불필요 (스키마 변경이 없는 한) |
| `app/services/vantiq_ingest/service.py` + `sender.py` | telemetry lane 재사용 + alarm 직행 lane | alarm 경로는 변경 금지. telemetry lane은 seam을 공유하므로 수정 불필요 |
| `app/services/event_delivery/*` | 메모리 outbox + HTTP push (`/api/events`) | DB 미사용. 수정 불필요 |
| `app/services/event_generation/*` | 룰 평가 (`RuleAction` 포함, 메모리 내) | DB 미사용. 수정 불필요 |

## 4. PostgreSQL 종속 항목 전체 목록 (실제 코드에서 확인)

1. 플레이스홀더 `$n` — `telemetry_repository._insert_sql/_count_sql/_select_sql`,
   전 manager SQL (`SELECT 1`, `pg_database`, `information_schema`, `pg_indexes`).
2. `INSERT ... ON CONFLICT (message_id) DO NOTHING` — 멱등 핵심
   (`telemetry_repository.py:74-77`).
3. `copy_records_to_table` — asyncpg 고유 고속 경로. 기본값 `insert_strategy==copy`
   (`config/postgres.json:52`). 테이블/스키마 분리 전달이 필수라는 주석이 코드에 있다.
4. `transaction()` + `tx.atomic()` 원자 검증 — `persist_rows` 가 save+`count(*)` 를
   같은 트랜잭션에서 수행한다.
5. DDL/카탈로그 — `information_schema.schemata/tables/columns`, `pg_indexes`,
   `CREATE SCHEMA/TABLE/INDEX`, `TIMESTAMPTZ DEFAULT now()`,
   `DatabaseManager` 의 `pg_database` + `CREATE DATABASE`.
6. `SELECT count(*) WHERE batch_id` 검증 + `LIMIT/OFFSET` 페이징 load.
   `load.order_by` (`batch_index ASC`) 는 config 검증 후 SQL에 verbatim 삽입된다.
7. JSONB `payload` 컬럼. `_restore_point` 의 asyncpg Record probe 분기 포함.
8. pool factory kwargs — `min_size/max_size/command_timeout/timeout/max_queries/
   max_inactive_connection_lifetime` (asyncpg 전용).
9. 예외 계층 — `PostgresError` 기반 `_with_retry` (validation만 즉시 raise).
   `failure_policy` (`raise`/`drop`/`return_verified`) 분기와
   `allow_forward_without_db` (기본 `false`, `postgres.json:70-71`).
10. DSN 조립 — `postgresql://user:***@host:port/db?sslmode=...` 형태.
    `connect_timeout` 을 DSN에 넣지 않는다는 명시적 주석이 있다.
11. `ConfigLoader` SQL 타입 allowlist — `TEXT/VARCHAR/CHAR/SMALLINT/INTEGER/BIGINT/
    REAL/DOUBLE PRECISION/NUMERIC/BOOLEAN/JSONB/BYTEA/TIMESTAMP/TIMESTAMPTZ` 외 거부.
12. `created_at` managed 컬럼 자동 부가 (`schema_manager.py:21,98-102`).

## 5. Save/Load 계약 및 예외 동작

- `SaveResult(batch_id, requested, stored)`.
- `stored != len(rows)` 이면 `SaveError` (같은 `message_id` 가 다른 batch에
  이미 저장된 경우도 이 케이스다).
- 재시도는 같은 `batch_id` 를 재사용한다. 새 id를 매번 만들면
  `message_id UNIQUE` 때문에 count 불일치로 전체 실패가 된다.
- `prepare_rows` 는 순수 CPU라 스레드 오프로드가 가능하다
  (BatchedSaver가 `asyncio.to_thread` 로 호출한다).
- `load` 는 `fetch_batch_size` (기본 5000) 단위 페이징. `limit` 지정 시 조기 반환.
- `save_and_load` 는 save 예외 시 policy가 `drop`/`return_verified` 이면 `[]`,
  아니면 raise. save 성공 후 load 예외 시에도 동일하다.
  `requested == 0` 이면 `[]`.
- `BatchedSaver._persist_fallback` 은 batch 실패 시 `load(bid)` 로 실제 저장된
  교집합만 forward한다. 전부 실패면 `_forward_or_drop` 으로 fail-open 여부를 본다.
- composition 레벨 `_persist_points` 예외 시 `_postgres_dropped += len(items)` 후
  `allow_forward_without_db` 가 true일 때만 원본 반환, 아니면 `[]` (fail-closed).
- `initialize()` 실패는 pool teardown 후 `initialized=False` 유지.
  `save()`/`load()` 사전 호출은 `PostgresError`.
- `health_check()` — 미초기화면 `{"status":"uninitialized"}`,
  아니면 `ConnectionManager.check()` 결과에 따라 `healthy`/`degraded`.
- `close()` — idempotent. 재초기화 허용.

## 6. 실제 영속화 대상 데이터 목록

DB에 실제로 저장되는 것은 `TelemetryPoint` 1종뿐이다.

- `batch_id` (TEXT, framing), `batch_index` (INTEGER, framing).
- `equipment_id`, `equipment_type`, `signal_id`, `event_time` (epoch-ms BIGINT),
  `seq`, `message_id` (UNIQUE), `value` (TEXT 표시 복사본),
  `unit`, `quality` (문자열), `source`.
- `payload` (JSONB, 정본): 위 필드 + typed `value` 원본.
  `store_raw_payload=true` 이면 `payload["raw"]` 로 원본 gateway payload 임베드.
- `created_at` (TIMESTAMPTZ, 서버 관리, 쓰기 금지).

DB에 저장되지 않는もの:

- vantiq alarm (`fab.events`): `VantiqEventSender` 로 `/api/events` 직행. DB 미경유.
- event transitions: `EventGenerationService.evaluate` → `EventDeliveryService`
  메모리 outbox → `EventPushAdapter` HTTP push. DB 미사용.
- `RuleAction` (`event_generation/models.py`): 메모리 내 룰 정의. DB 미사용.
- transport batch (`/api/ingest` payload): HTTP wire format. DB 미사용.
- measurement JSONL: 파일 출력 (`results/` 또는 `MEASUREMENT_OUT_DIR`). DB 미사용.
- `PersistenceLane`: 현재 `NullWriter`라 `submit()` 이 전부 drop으로 카운트된다.
  실제 verified-forward 경로와 별개이며 dormant 상태다.
- API 조회 (`/api/telemetry/latest`, `/api/events`, stats): composition 인메모리
  스냅샷 (`_latest` deque 등) 읽기. DB 직접 조회 없음.

## 7. 이벤트 및 Action 데이터의 현재 저장 경로

- 이벤트 평가: `RelayComposition._ingest_point` 에서 `event_service.evaluate(point)`
  (telemetry 전달과 분리, 예외가 telemetry를 깨지 않음).
- 이벤트 전달: `delivery.enqueue(transitions)` → `EventDeliveryService`
  (메모리 `EventOutbox` + background worker + `EventPushAdapter.post_batch`) →
  `POST $PRODUCT_EVENTS_URL` 또는 ingest URL의 `/api/ingest` 를 `/api/events` 로
  치환한 URL.
- vantiq alarm 전달: `VantiqEventSender` (자체 bounded queue + background POST loop,
  `EventPushAdapter` 재사용) → `POST $VANTIQ_EVENTS_URL` (없으면 위와 같은 유도 규칙).
- Action (`RuleAction`): `data/event-policies` YAML에서 로드된 룰 정의의 일부로
  메모리에만 존재한다. 별도 저장 경로가 코드에 없다.
- 결론: PostgreSQL 외에 이벤트/Action 데이터를 저장하는 경로는 코드에 없다.

## 8. 기존 테스트 및 실행 명령

테스트 러너: `pytest` (`pytest.ini`: `testpaths = tests`, `addopts = -ra -q`).

PostgreSQL 관련 테스트 파일 (전부 fake 기반, 기본 suite에서 실행됨):

- `tests/test_postgres_batch_saver.py` — `save_and_load` double + 실패 주입.
- `tests/test_postgres_client.py` — fake pool factory 주입. 실제 PG 없음.
- `tests/test_postgres_config.py` — ConfigLoader 검증.
- `tests/test_postgres_hardening.py` — startup teardown, fail-open/drop 정책,
  COPY 테이블/스키마 분리, DSN param 검증 등.
- `tests/test_postgres_managers.py` — manager fake 기반.
- `tests/test_postgres_pipeline.py` — composition seam passthrough recorder.
- `tests/test_postgres_repository.py` — `_FakePool` 기반 row/SQL 검증.
- `tests/test_postgres_schema.py` — DDL/drift 검증.
- `tests/test_postgres_service.py` — service roundtrip (fake).
- `tests/test_persistence_lane.py` — lane 단독 테스트.

실서버 테스트:

- `tests/test_postgres_integration.py` — `POSTGRES_INTEGRATION=1` 일 때만 실행.
  `ConfigLoader.load()` + `PostgresClient` + `ConnectionManager.check()` 실연결.
  기본 suite에서는 skip된다.

대표 실행 명령:

```powershell
.venv\Scripts\python.exe -m pytest tests/test_postgres_service.py -q
.venv\Scripts\python.exe -m pytest tests/test_postgres_repository.py tests/test_postgres_batch_saver.py -q
.venv\Scripts\python.exe -m pytest tests/ -q
$env:POSTGRES_INTEGRATION=1; .venv\Scripts\python.exe -m pytest tests/test_postgres_integration.py -q
tools/verify_pg_path.py      # pg 경로 검증 스크립트 (repo에 존재)
tools/check_schema_alignment.py
```

DB 없이 실행 가능한 명령 (현재 기본값 `POSTGRES_ENABLED=0`):

```powershell
.venv\Scripts\python.exe main.py  # generate 모드, DB bypass
```

## 9. Cassandra 전환 시 예상되는 변경 지점

아래는 "client 객체만 바꾸면 된다" 수준이 아니라는 점을 고정한 것이다.
실제 교체가 필요해 보이는 자리만 나열하고, 방식은 정하지 않는다.

1. `TelemetryRepository` 의 SQL 3종 (`_insert_sql/_count_sql/_select_sql`)
   → CQL 동등물 (`IF NOT EXISTS`, 토큰 페이징, `ALLOW FILTERING` 회피 등 재설계 필요).
2. `copy_records_to_table` 고속 경로 → CQL bulk 경로 또는 strategy 분기.
3. `transaction() + atomic()` 원자 검증 → CQL 경량 트랜잭션으로는 동일 보장 불가.
   "저장 후 검증" 계약 자체를 재정의해야 할 가능성이 있다.
4. `SchemaManager` / `DatabaseManager` 전체 → keyspace/table ensure 로직으로 교체.
   (CQL `IF NOT EXISTS`, clustering order, 단일 노드 RF=1은 SchemaManager 쪽에서만 정의.
   Compose 초기화 스크립트와 중복 정의 금지.)
5. `ConnectionManager` probe → CQL 헬스체크 교체.
6. `PostgresClient` pool/semaphore/timeout → CQL 세션/동시성 모델 교체.
7. `ConfigLoader` + `postgres.json` → CQL용 config 스키마 교체
   (contact points, keyspace, table, consistency, RF 등. PG 타입 allowlist 재사용 불가).
8. 예외 매핑 — CQL 드라이버 예외를 `PostgresError` 계층 (또는 후속 공통 계층)으로
   매핑하는 shim이 없으면 `_with_retry` 와 `failure_policy` 가 오작동한다.
9. `PostgresService.initialize()` 의 직접 생성 지점
   (`PostgresClient/SchemaManager/...` 를 직접 `new` 하는 부분) → factory화 선행 필요.
   현재 `client_factory` / `admin_factory` / `pool_factory` 주입은 있으나,
   repository/manager 생성까지 교체하려면 이 지점을 열어야 한다.
10. `composition.py` — 전환 방식에 따라 생성 지점 변경 필요 가능.
    seam 3종 (`_persist_points` / `_persisted_publish` / `_ingest_point`) 은
    Service 시그니처가 유지되면 손대지 않아도 된다.

가장 깨끗한 절단면은 `PostgresService ↔ TelemetryRepository` 경계
(`prepare_rows` / `persist_rows` / `load`, `SaveResult`) 이다.
얕은 교체 (client 메서드 시그니처만 맞추기)는 4절의 SQL·DDL을 피할 수 없어 실패한다.

## 10. 확인되지 않은 사항 및 위험 요소

1. `BatchedSaver` 의 `max_batch`/`max_wait_ms` 기본값 불일치:
   코드 기본값은 `1000`/`100ms` (`batch_saver.py`) 이나,
   `postgres.json` 의 `storage.batch_size` 는 `5000` 이다.
   composition은 `max_batch=self._postgres.max_batch_size` 로 후자를 넘긴다.
   어느 값이 운영 기준인지 코드만으로 확정하지 못했다. (Cassandra 배치 설계 시 재확인 필요.)
2. Vantiq REST 포트와 gateway REST 마운트의 `message_id`/`batch_id` 발번 규칙 공유 여부:
   멱등 키 충돌 가능성은 코드 추적만으로 확정하지 못했다.
3. `allow_forward_without_db=true` + `failure_policy=drop` 조합 시
   `BatchedSaver._forward_or_drop` 과 `PostgresService.save_and_load` 의 drop 중복 계산 여부:
   카운터 흐름을 정밀 추적하지 못했다.
4. `tools/verify_pg_path.py` / `tools/check_schema_alignment.py` 와
   `configs/postgres.json` 대 `app/services/postgres/config/postgres.json` 중
   운영 기본값으로 쓰이는 파일: `ConfigLoader` 는 후자를 기본값으로 가리키나,
   `Settings.postgres_config_path` 기본값 (`None` → 후자 사용)과 운영 배포 값을
   확정하지 못했다.
5. Python 3.12.10 + `cassandra-driver` 비동기 호환성: 드라이버가 현재 미설치이므로
   (`pip show cassandra-driver` → not found) 코드 기준으로 호환성을 확정하지 못했다.
   `cassandra-driver` 는 자체 동기 API + 선택적 gevent/asyncio 지원 구조라
   Relay의 `asyncio` hot-path와 결합 방식을 별도 검증해야 한다. 미확인.
6. CQL 스키마 (keyspace/table, RF, consistency, clustering order): 이번 조사 범위에
   SchemaManager 설계가 없으므로 전부 미정이다. 로컬 단일 노드 개발용 RF=1 전제만 고정한다.
7. `persistence/lane.py` 에 실제 writer를 붙일 계획인지, lane은 폐기하고
   `BatchedSaver` 로 일원화하는지: 결정 기록이 코드에 없다. 미확인.
8. `pc5_compat/` 디렉토리 (`gateway_ingest/pc5_compat`): 이번 조사 범위 밖이라 읽지 않았다.
   구 스키마 호환 dialect인지 확정하지 못했다.
