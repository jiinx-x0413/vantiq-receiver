
/architect

1단계의 조사 결과를 기반으로 PostgreSQL과 Cassandra를 함께 지원하는 저장소 아키텍처를 설계하라.

먼저 다음 문서를 읽는다.

- docs/cassandra-migration/00-context.md
- docs/cassandra-migration/01-codebase-audit.md

## 목표

최종적으로 Relay Server는 환경변수만으로 저장소를 선택할 수 있어야 한다.

DB_BACKEND=postgres
DB_BACKEND=cassandra

기존 PostgreSQL 구현은 유지한다.

Cassandra는 독립적인 Backend로 추가한다.

## 아키텍처 설계 요구사항

### 1. 공통 서비스 계약

PostgresService가 현재 외부에 공개하는 API를 기준으로 공통 서비스 계약을 설계한다.

initialize
save
load
save_and_load
prepare_rows
persist_rows
health_check
close

실제 코드에서 확인한 시그니처와 반환 타입을 기준으로 한다.

필요하면 StorageService Protocol 또는 동등한 최소 추상화를 도입한다.

단, asyncpg와 Cassandra Driver를 동일한 Client 인터페이스로 억지로 추상화하지 않는다.

DB별 Client, Repository, SchemaManager는 독립적으로 유지한다.

### 2. Cassandra Backend 구조

현재 프로젝트의 디렉터리 규칙을 고려해 다음 역할을 분리한다.

- CassandraService
- CassandraClient
- TelemetryRepository
- SchemaManager
- Config
- Exceptions
- Row/JSON Mapper

기존 PostgresService와 비교하여 각 구성요소의 책임을 명확히 정의한다.

### 3. Cassandra 데이터 모델

먼저 현재 코드의 모든 조회 패턴을 식별한다.

최소한 다음 사항을 설계한다.

- batch_id로 batch 데이터 전체 조회
- batch_index 기준 순서 보장
- message_id를 이용한 중복 및 재시도 처리
- TelemetryPoint 원본 JSON 보존 및 복원
- 이벤트 및 Action이 기존에 DB에 저장되는 경우 해당 데이터 조회 패턴
- 대량 쓰기와 동시 읽기
- 최대 배치 크기와 파티션 크기

조회 패턴에 맞춰 Partition Key, Clustering Key 및 추가 컬럼을 설계한다.

모든 데이터를 한 테이블에 무조건 넣지 않는다.

반대로 조회 패턴상 별도 테이블이 필요하지 않다면 과도하게 분리하지 않는다.

### 4. Verified-forward 보존

가장 중요하다.

현재 PostgreSQL은 저장 후 동일 batch_id의 데이터를 다시 읽고, 요청 데이터와 저장 데이터의 일치 여부를 검증한다.

Cassandra는 PostgreSQL의 transaction + count(*) 방식과 동일하게 구현할 수 없으므로 대체 검증 방식을 설계한다.

다음 사항을 반드시 검토한다.

- INSERT 완료 여부
- 저장 후 Read-back 검증
- 기대한 레코드 수와 실제 레코드 수 확인
- message_id 및 batch_index 정합성
- payload JSON 복원 및 동등성 비교
- 일부 레코드만 저장된 경우 처리
- Load 실패 및 타임아웃 처리
- fail-closed 및 기존 allow_forward_without_db 정책 유지

COUNT(*) 풀스캔으로 검증하지 않는다.

LIMIT/OFFSET 방식도 그대로 이전하지 않는다.

Cassandra의 Paging 또는 동등한 페이지 처리 방식을 검토한다.

### 5. 멱등성 검토

PostgreSQL의 UNIQUE(message_id) + ON CONFLICT DO NOTHING이 실제로 보장하던 범위를 확인한다.

Cassandra의 Upsert, IF NOT EXISTS, Lightweight Transaction 및 별도 dedup 테이블 등의 대안을 비교한다.

특히 다음 두 가지를 구분한다.

- 동일 batch_id로 재시도하는 경우
- 동일 message_id가 서로 다른 batch_id에 나타나는 경우

기존 전역 message_id 유일성 계약을 조용히 약화시키지 않는다.

여러 테이블에 걸친 원자성이 불가능한 경우 그 한계와 대안을 문서화한다.

LWT를 사용할 경우 성능 비용까지 설계 문서에 기록한다.

### 6. Client와 비동기 처리

기존 Relay Server가 asyncio 기반이라는 점을 고려한다.

Cassandra Python Driver의 동기 API를 이벤트 루프에서 직접 blocking 호출하지 않는다.

execute_async, asyncio wrapping, 제한된 executor 등 적절한 방법을 비교하여 결정한다.

다음을 설계한다.

- Session 및 Cluster lifecycle
- Prepared Statement
- Connection Pool
- 동시 요청 제한
- Rate Limiter
- Timeout
- Retry
- Cassandra 예외 매핑
- graceful shutdown

대량 쓰기에 무조건 Batch Statement를 사용하지 않는다.

### 7. 환경설정

다음 선택 구조를 설계한다.

DB_BACKEND=postgres 또는 cassandra

PostgreSQL 설정과 Cassandra 설정은 서로 분리한다.

양쪽 설정을 미리 구성해두면 실제 전환 시 DB_BACKEND만 변경하면 되도록 한다.

기존 PostgreSQL 설정과 기본값을 깨뜨리지 않는다.

Cassandra Host, Port, Keyspace, Replication, 인증, Read/Write Consistency 등 필요한 설정을 정의한다.

### 8. Composition

composition.py에서는 선택된 Backend만 생성하고 초기화하도록 설계한다.

두 DB를 동시에 초기화하지 않는다.

GatewayIngressService, VantiqIngressService, TelemetryPoint, BatchedSaver, ShardedSaver의 역할과 계약은 유지한다.

generate 모드와 hot-path를 모두 지원한다.

## 결과물

docs/cassandra-migration/02-architecture-design.md

포함할 내용:

- 최종 클래스 구조
- 디렉터리 및 파일 구성
- Backend 공통 인터페이스
- Cassandra 테이블 DDL 초안
- Partition/Clustering Key 설계 근거
- Save/Load 흐름
- Verified-forward 검증 알고리즘
- 멱등성 설계
- 비동기 Client 설계
- 환경변수 목록
- 기존 코드 수정 범위
- 위험 요소와 대안 비교
- 구현 순서

설계가 확정되지 않은 사항은 임의로 결정하지 말고 선택지와 판단 근거를 명시한다.

이 단계에서는 실제 소스 코드를 수정하지 않는다.
