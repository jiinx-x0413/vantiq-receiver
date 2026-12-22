# PostgreSQL 연동 (Relay Server)

Relay Server의 정규화 텔레메트리(`TelemetryPoint`)를 PostgreSQL에 저장하고,
저장한 배치만 다시 읽어 Isaac Sim 전송 경로로 전달하는 fail-closed 영속 계층이다.
외부 코드는 `PostgresService`만 사용한다.

- 기본값: 비활성 (`POSTGRES_ENABLED=0`). 비활성 시 DB 코드가 동작하지 않으며
  기존 generate/gateway 경로와 바이트 단위로 동일하게 동작한다.
- 활성 시: 저장+재조회가 모두 성공한 검증 포인트만 `_ingest_point()`으로 전달된다.
  실패 시 해당 포인트는 드롭되고 카운트된다 (전송로 우회 없음).

## 1. Windows 11 로컬 설치 (PostgreSQL 미설치 상태 기준)

> 이 문서는 Windows 11 + `winget` 사용 가능 환경을 기준으로 작성했다
> (확인일 기준 `winget.exe` 존재, `psql`/`pg_ctl` 없음,
> `C:\Program Files\PostgreSQL` 없음, PostgreSQL Windows 서비스 없음).
> 설치는 사용자 승인 후 직접 수행해야 한다. 아래 명령은 안내용이며,
> 이 저장소의 어떤 스크립트도 시스템·패키지를 변경하지 않는다.

### A. 설치 여부 확인

```powershell
Get-Command psql, pg_ctl -ErrorAction SilentlyContinue
Test-Path 'C:\Program Files\PostgreSQL'
Get-Service -Name 'postgresql*' -ErrorAction SilentlyContinue
```

 셋 다 비어 있으면 미설치 상태다.

### B. 설치 (택 1, 관리자 권한 PowerShell 필요)

```powershell
# winget (권장, 버전은 설치 시점 stable을 기록할 것)
winget install --id PostgreSQL.PostgreSQL -e
```

또는 EDB 공식 인스톨러(`https://www.enterprisedb.com/downloads/postgres-postgresql-downloads`)
를 받아 실행한다. 설치 중 Port는 기본 `5432`를 유지한다 (변경 시
`postgres.json`의 `connection.port`를 동일하게 맞춘다). `postgres` 슈퍼유저
비밀번호를 정하고 안전한 곳에 보관한다.

### C. 서비스 및 접속 확인

```powershell
Get-Service -Name 'postgresql-x64-*'   # Running 확인
$env:Path += ';C:\Program Files\PostgreSQL\<VERSION>\bin'
psql -U postgres -h localhost -c 'select version();'
```

`<VERSION>`은 설치된 실제 디렉터리 이름으로 치환한다 (버전을 가정하지 않는다).
`select version();` 출력의 버전 문자열을 운영 기록에 남긴다.

## 2. 계정 (최소 권한 분리)

서비스 계정에는 `CREATEDB`를 주지 않는다. Database 생성은 관리용 연결이 담당한다.

```sql
-- 관리자(psql -U postgres)로 실행
CREATE ROLE relay_svc LOGIN PASSWORD '<강력한-비밀번호>';
CREATE DATABASE relay OWNER relay_svc;
-- relay_svc는 CREATE DB 권한 없이 relay DB 안에서만 DDL/DML 수행
```

`postgres.json` 기본값은 `database=relay`, `username=relay_svc`,
`admin_database=postgres`, `admin_username=postgres`,
`create_database_if_missing=true` 다. DB가 이미 있으면 생성 단계는
`exists`로 끝나며, 없으면 관리용 연결이 `CREATE DATABASE "relay"`를
실행한다 (트랜잭션 밖, 동시 생성 경합은 `duplicate_database`로 수렴).

## 3. Database 확인

```sql
\c relay
\dn                       -- telemetry 스키마 확인
\d telemetry.points       -- 13개 config 컬럼 + created_at 확인
\di telemetry.*           -- ix_points_batch 확인
SELECT count(*) FROM telemetry.points WHERE batch_id = '<batch_id>';
```

테이블은 `SchemaManager.ensure_table()`이 `create_if_missing=true`일 때만
생성한다. 이미 존재하는 테이블은 구조 비교 후 재사용하며, 불일치 시
`SchemaMismatchError`로 중단한다 (자동 ALTER/DROP/TRUNCATE 없음).

## 4. 환경변수 (.env)

`.env.example`을 복사해 `.env`를 만든다. 비밀번호는 절대 Git에 올리지 않는다.

```env
POSTGRES_ENABLED=1
POSTGRES_PASSWORD=<relay_svc 비밀번호>
POSTGRES_ADMIN_PASSWORD=<postgres 슈퍼유저 비밀번호>
# POSTGRES_CONFIG_PATH=   # 비우면 app/services/postgres/config/postgres.json
```

`POSTGRES_CONFIG_PATH`를 지정하면 해당 JSON을 대신 읽는다.
비밀번호 해석 순서: 실제 export된 환경변수가 `.env` 파일값보다 항상 우선한다
(파일은 부족분만 채운다).

## 5. 실행 확인

```powershell
# 1) 드라이버 설치 (venv 한정, 시스템 변경 없음)
.venv\Scripts\python.exe -m pip install -r requirements.txt  # asyncpg 포함

# 2) 연결·스키마 확인 (DB 필요, 읽기 전용 아님: 테이블 생성 가능)
$env:POSTGRES_INTEGRATION = '1'
.venv\Scripts\python.exe -m pytest tests/test_postgres_integration.py -q

# 3) Relay 실행 (generate)
$env:DATA_SOURCE = 'generate'
.venv\Scripts\python.exe main.py

# 4) Relay 실행 (gateway) — 브로커 별도 기동 필요
$env:DATA_SOURCE = 'gateway'
.venv\Scripts\python.exe main.py

# 5) 상태 확인
# GET /health               -> postgres: {status: enabled|disabled, dropped: N}
# GET /health/postgres      -> 상세 (SELECT 1 프로브; degraded 시 503)
# GET /ready
```

DB 저장 확인은 `telemetry.points`의 `batch_id`별 `count(*)`와
`health()["postgres"]["dropped"]` 카운터로 한다. Isaac Sim 전송은 기존
`/api/ingest` 경로 그대로이며, DB 검증분을 통과한 포인트만 전달된다.

## 6. postgres.json 설정 레퍼런스

파일: `app/services/postgres/config/postgres.json`.
`ConfigLoader`가 타입·범위·식별자·시크릿 존재를 검증한다.
`connection`의 비밀번호는 JSON에 두지 않고 `*_env` 이름으로 참조한다.

### connection

| 키 | 타입 | 기본값 | 범위/효과 |
|---|---|---|---|
| host | str | localhost | 서버 주소 |
| port | int | 5432 | 1–65535 |
| database | str | relay | 식별자 규칙, 서비스 DB |
| username | str | relay_svc | 서비스 계정 (DML/DDL만, CREATEDB 불필요) |
| password_env | env명 | POSTGRES_PASSWORD | 값은 환경변수에만 존재 |
| connect_timeout_seconds | number | 5.0 | > 0, 도달성 체크 예산 |
| sslmode | enum | prefer | disable/allow/prefer/require/verify-ca/verify-full |
| admin_database | str | postgres | 관리용 연결 DB |
| admin_username | str | postgres | 관리용 계정 (CREATEDB 필요) |
| admin_password_env | env명 | POSTGRES_ADMIN_PASSWORD | 값은 환경변수에만 존재 |
| create_database_if_missing | bool | true | false면 DB 부재 시 `DatabaseMissingError`로 startup 실패 |

### pool

| 키 | 타입 | 기본값 | 범위/효과 |
|---|---|---|---|
| min_size | int | 2 | >= 1, 유지 커넥션 |
| max_size | int | 10 | min..100, 풀 상한 |
| command_timeout_seconds | number | 30.0 | > 0, 문장 기본 타임아웃 |
| max_queries | int | 10000 | >= 1, 커넥션당 최대 쿼리 |
| max_inactive_connection_lifetime | number | 300.0 | >= 0, 유휴 수명 |

### concurrency

| 키 | 타입 | 기본값 | 범위/효과 |
|---|---|---|---|
| max_concurrent_operations | int | 8 | 1–1024, 세마포어. 배치 전체가 한 슬롯을 잡으므로 큰 배치가 병목이 될 수 있음 |
| max_operations_per_second | number | 100.0 | >= 0. **0이면 레이트 리미터 비활성화**. 기본 100은 gateway 단건 경로의 구조적 상한이므로 실부하 전 조정 필요 |
| acquire_timeout_seconds | number | 5.0 | > 0, 세마포어+풀 획득 예산. 초과 시 `AcquireTimeoutError` → fail-closed 드롭 |

### schema

`schema_name`/`table_name`은 식별자 규칙. `columns` 각 항목은
`{name, type, nullable, primary_key?, unique?, default?, index?}`.
`type`은 허용 목록(TEXT/VARCHAR(n)/CHAR(n)/SMALLINT/INTEGER/BIGINT/
REAL/DOUBLE PRECISION/NUMERIC(p[,s])/BOOLEAN/JSONB/BYTEA/TIMESTAMP/
TIMESTAMPTZ)만 가능하며 그 외는 로드 거부된다. `indexes`는
`{name, columns[], unique?}`이며 `unique: true`는 `CREATE UNIQUE INDEX`를
생성한다. 존재하는 테이블과 하나라도 다르면 `SchemaMismatchError`로
중단한다 (자동 변경 없음). `created_at TIMESTAMPTZ DEFAULT now()`는
모듈이 관리하는 감사 컬럼으로 자동 부가된다.

`value` 컬럼 기본값은 `TEXT`이다. `TelemetryPoint.value`가
`float|int|str|bool`이므로 DOUBLE PRECISION에 두면 str/bool 포인트가
INSERT에서 실패해 배치 전체가 드롭되기 때문이다. JSONB `payload`가
원본 타입 그대로를 보존하므로 round-trip은 정확하다.

### storage

| 키 | 타입 | 기본값 | 효과 |
|---|---|---|---|
| batch_size | int | 100 | 1–10000, `executemany` 청크 단위 |
| insert_strategy | enum | executemany | `executemany`(ON CONFLICT DO NOTHING) 또는 `copy` |
| store_raw_payload | bool | true | true + caller가 raw 제공 시 `payload["raw"]`에 임베드 |
| batch_id_column | 식별자 | batch_id | 실존 컬럼 참조 필수 |
| batch_index_column | 식별자 | batch_index | 순서 보장 키 |
| payload_column | 식별자 | payload | 정규화 전체 JSONB |

### load

| 키 | 타입 | 기본값 | 효과 |
|---|---|---|---|
| fetch_batch_size | int | 100 | 1–10000, `LIMIT/OFFSET` 페이징 단위 |
| order_by | str | batch_index ASC | 실존 컬럼만 허용, 순서 보장 근거 |
| query_timeout_seconds | number | 5.0 | > 0, 조회 타임아웃 |

### retry

`PostgresService.save/load`이 `max_attempts`회(최소 1회)까지 같은 batch_id로
재시도한다. `initial_delay_ms`→`max_delay_ms` 상한의 지수 백오프
(`backoff_multiplier`). `SaveValidationError`는 재시도하지 않는다.
검증 전용 필드가 아니라 실제 재시도 루프가 소비한다.

### error_handling

| 키 | 타입 | 기본값 | 효과 |
|---|---|---|---|
| failure_policy | enum | raise | `raise`(전파→심에서 드롭+카운트), `drop`/`return_verified`(빈 결과 반환). 원자적 배치라 부분 반환은 없으며 둘 다 `[]`와 동일 |
| allow_forward_without_db | bool | false | true일 때만 DB 실패 시 미검증 포인트를 그대로 전달 (명시적 opt-in) |

## 7. 모듈 구조

```text
app/services/postgres/
├── __init__.py            # PostgresService만 공개 (유일한 외부 진입점)
├── exceptions.py          # PostgresError + 연결/DB/풀/타임아웃/스키마/저장/로드 예외
├── postgres_service.py    # 파사드: initialize/save/load/save_and_load/health_check/close (+재시도·failure_policy)
├── clients/
│   └── postgres_client.py # asyncpg 풀 소유, 세마포어+리미터+타임아웃, executemany/copy, transaction
├── config/
│   ├── postgres.json      # 위 §6의 실제 설정
│   └── config_loader.py   # JSON 파싱·타입/범위/식별자/SQL타입 allowlist·시크릿 검증
├── managers/
│   ├── connection_manager.py # SELECT 1 도달성 (이중 타임아웃 바운드)
│   ├── database_manager.py   # 존재 확인 + 관리용 연결 CREATE (경합 수렴, 권한 오류 구분)
│   └── schema_manager.py     # ensure-only DDL + 드리프트 비교 (불일치 시 중단, 파괴 DDL 없음)
└── repositories/
    └── telemetry_repository.py # 배치 저장(ON CONFLICT 멱등+count 검증)/batch_id 조회/순서 보장/JSONB 복원
```

## 8. 데이터 흐름

### DATA_SOURCE=generate

```mermaid
flowchart TD
    F[DataGenerationFacade.tick_produce] --> P[composition._persist_points tick list]
    P -->|PostgresService.save_and_load| DB[(PostgreSQL: save batch + count verify + load WHERE batch_id ORDER BY batch_index)]
    DB --> I[composition._ingest_point per verified point]
    I --> B[Batcher split_batches]
    B --> T[TransportService -> Isaac Sim /api/ingest]
    P -- "DB 실패 (fail-closed)" --> X[dropped 카운트 + 로그, 전송 없음]
    P -- "POSTGRES_ENABLED=0" --> I
```

### DATA_SOURCE=gateway (Kafka / MQTT / REST 공통)

```mermaid
flowchart TD
    K[Kafka handle_record] --> S[GatewayIngressService.submit queue]
    M[MQTT handle_message] --> S
    R[REST ingest_telemetry 202] --> S
    S --> N[dialect.normalize + Validation]
    N --> D[Dedup-before-seq + relay-minted seq/message_id]
    D --> P[composition._persisted_publish per point]
    P -->|PostgresService.save_and_load| DB[(PostgreSQL: save batch + count verify + load WHERE batch_id ORDER BY batch_index)]
    DB --> I[composition._ingest_point]
    I --> B[Batcher split_batches]
    B --> T[TransportService -> Isaac Sim /api/ingest]
    P -- "DB 실패 (fail-closed)" --> X[dropped 카운트 + 로그, 전송 없음]
    P -- "POSTGRES_ENABLED=0" --> I
```

Receiver/Normalizer/Validation/Dedup/Batcher/TransportService는 수정 없이
그대로이며, DB 심은 `_ingest_point` 이전의 단일 지점에만 존재한다
(리시버별·중복 DB 코드 없음).

## 9. 알려진 제한 (측정 전제)

- 이 환경에는 PostgreSQL 서버와 `asyncpg`가 없으므로(확인됨),
  모든 PG 동작 수치는 **NOT MEASURED**다. `tests/test_postgres_integration.py`
  는 `POSTGRES_INTEGRATION=1` + 실DB에서만 실행되며 현재 skip된다.
- 구조적 상한(측정 아님): gateway 단건 경로는 포인트당 save+count+load
  라운드트립이며 기본 리미터 100 ops/s가 천장이다. 5k~100k 목표 검증 전에는
  어떤 처리량 주장도 하지 않는다. 베이스라인 절차:
  동일 seed·config로 `POSTGRES_ENABLED=0 vs 1` 비교, p50/p95 + drop 카운트 기록.
- `value` 비수치 포인트는 TEXT 컬럼 + JSONB 원본으로 보존된다.
  교차 batch의 `message_id` 재사용은 전체 배치 실패가 되므로,
  재시도는 반드시 같은 `batch_id`를 재사용해야 한다.
