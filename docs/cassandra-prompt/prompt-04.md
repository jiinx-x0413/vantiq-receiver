
/poteto-mode

이전 단계에서 작성한 조사, 설계 및 테스트 결과를 기반으로 Cassandra Backend를 구현하라.

반드시 다음 문서를 먼저 읽는다.

- docs/cassandra-migration/00-context.md
- docs/cassandra-migration/01-codebase-audit.md
- docs/cassandra-migration/02-architecture-design.md
- docs/cassandra-migration/03-test-plan.md

## 구현 목표

현재 PostgreSQL 저장 구조를 유지하면서 독립적인 Cassandra Backend를 추가한다.

이 단계에서는 Cassandra 자체 구현에 집중한다.

DB_BACKEND 환경변수와 composition.py의 최종 Backend 선택 로직은 다음 단계에서 통합한다.

## 1. CassandraClient

Cassandra 연결 및 통신을 담당한다.

책임:

- Cluster 생성 및 관리
- Session 생성 및 재사용
- Prepared Statement 관리
- 비동기 쿼리 실행
- Timeout
- 동시 요청 제한
- Rate Limiting
- Retry
- Connection lifecycle
- Health Check
- Graceful shutdown

기존 PostgresClient의 semaphore, timeout, rate limiter 설계를 참고하되 asyncpg 전용 구조를 복사하지 않는다.

asyncio 이벤트 루프에서 blocking 쿼리를 직접 실행하지 않는다.

드라이버의 비동기 실행 또는 제한된 executor 기반 실행 방식을 사용한다.

## 2. Cassandra SchemaManager

Cassandra 전용 Keyspace 및 Table DDL을 담당한다.

- Keyspace 확인
- 필요 시 Keyspace 생성
- 테이블 생성 및 검증
- 기존 스키마와의 호환성 확인
- 초기화 과정의 멱등성

Replication Strategy와 Replication Factor를 코드에 무조건 하드코딩하지 않는다.

설계 문서에서 결정한 환경설정을 사용한다.

PostgreSQL의 DatabaseManager, SchemaManager를 재사용하지 않는다.

## 3. Cassandra Repository

기존 TelemetryRepository의 공개 동작을 기준으로 Cassandra 전용 Repository를 구현한다.

특히 다음을 구현한다.

- prepare_rows
- persist_rows
- load
- JSON payload serialization
- JSON payload restoration

prepare_rows는 CPU 작업으로 유지하고 persist_rows는 I/O 작업으로 분리한다.

기존 PostgreSQL의 다음 구현을 그대로 복사하지 않는다.

- SQL
- transaction
- executemany
- copy_records_to_table
- ON CONFLICT
- COUNT(*)
- LIMIT/OFFSET

대신 Cassandra에 맞는 Prepared Statement, Partition Key, Clustering Key, Paging을 사용한다.

대량 쓰기는 동시 실행 수를 제한한다.

모든 레코드를 무제한으로 동시에 전송하지 않는다.

CQL Batch Statement도 무조건 사용하지 않는다.

## 4. Verified-forward 구현

이번 구현의 가장 중요한 부분이다.

기존 계약은 다음과 같다.

Save
→ 동일 batch_id Load
→ 요청 데이터와 저장 데이터 검증
→ 검증된 Read-back 데이터만 반환

Cassandra에서는 transaction + count(*) 대신 설계 단계에서 확정한 검증 방식을 구현한다.

반드시 검증할 사항:

- batch_id 일치
- batch_index 및 순서
- 기대 레코드 수
- 실제 로드한 레코드 수
- message_id 정합성
- payload 내용
- 불완전한 저장 및 조회

저장 후 Read-back이 완료되지 않은 값을 정상 데이터처럼 반환하지 않는다.

기존 fail-open/fail-closed 동작은 공통 서비스 계층에서 동일하게 유지할 수 있도록 한다.

## 5. 멱등성

기존 PostgreSQL의 message_id UNIQUE 계약을 분석한 결과와 아키텍처 설계를 따른다.

동일 batch_id 재시도와 서로 다른 batch_id에서의 중복 message_id는 구분한다.

Cassandra의 Upsert만으로 기존 유일성 보장이 유지된다고 가정하지 않는다.

LWT를 도입한다면 필요한 범위만 사용하고 성능 영향을 기록한다.

부분 성공 이후 재시도했을 때 중복 또는 데이터 손상이 발생하지 않도록 구현한다.

## 6. CassandraService

외부 호출자는 DB 종류를 몰라도 기존 서비스와 동일한 방식으로 사용할 수 있어야 한다.

다음 인터페이스를 구현한다.

- initialize
- save
- load
- save_and_load
- prepare_rows
- persist_rows
- health_check
- close

실제 시그니처와 반환 타입은 기존 PostgresService 및 확정된 공통 계약에 맞춘다.

PostgresService의 new_batch_id 등 공통 유틸리티가 어디에 위치해야 하는지도 검토하되, 불필요한 이동은 하지 않는다.

## 7. 오류 처리

PostgreSQL 예외 계층을 Cassandra에서 재사용하지 않는다.

Cassandra 전용 예외 매핑을 구현하고 다음을 구분한다.

- 연결 실패
- 노드 사용 불가
- Read Timeout
- Write Timeout
- Unavailable
- 잘못된 쿼리
- 스키마 오류
- 직렬화 오류

재시도 가능한 예외와 재시도하면 안 되는 예외를 구분한다.

## 제한 사항

- 기존 PostgresService 내부 구현을 불필요하게 수정하지 않는다.
- GatewayIngressService와 VantiqIngressService를 수정하지 않는다.
- TelemetryPoint 데이터 모델을 변경하지 않는다.
- composition.py 전체를 재작성하지 않는다.
- PersistenceLane 및 NullWriter를 새로운 저장 경로로 오용하지 않는다.
- 기존 테스트를 삭제하거나 약화하지 않는다.

## 결과물

Cassandra Backend 전체 구현과 필요한 의존성 변경.

docs/cassandra-migration/04-cassandra-implementation.md

작성한 테스트를 실행하고 RED에서 GREEN으로 변경된 테스트를 기록한다.

아직 Backend 선택 Factory와 .env 통합은 하지 않는다.
