
/sharpen

현재 구현된 Cassandra Backend를 Relay Server에 통합한다.

앞선 모든 단계의 결과물을 확인한다.

- docs/cassandra-migration/00-context.md
- docs/cassandra-migration/01-codebase-audit.md
- docs/cassandra-migration/02-architecture-design.md
- docs/cassandra-migration/03-test-plan.md
- docs/cassandra-migration/04-cassandra-implementation.md

## 목표

.env의 DB_BACKEND 값만 변경하면 저장소가 전환되어야 한다.

예시:

DB_BACKEND=postgres

또는

DB_BACKEND=cassandra

두 저장소의 접속 설정은 미리 각각 구성해두며, 실행 시 선택된 저장소만 초기화한다.

## 1. Settings 통합

기존 Settings 구조를 확인하고 다음을 추가한다.

- DB_BACKEND
- Cassandra 전용 Config
- Cassandra 연결 정보
- Keyspace 설정
- Replication 설정
- Read Consistency
- Write Consistency
- Timeout
- 동시 요청 제한

기존 POSTGRES_* 설정은 유지한다.

DB_BACKEND 누락 시 기존 운영 호환성을 위해 postgres를 기본값으로 사용한다.

잘못된 DB_BACKEND 값이면 애플리케이션 시작 시 명확하게 실패하도록 한다.

선택된 Backend에 필요한 설정만 검증한다.

## 2. Backend Factory

저장소 선택을 담당하는 Factory를 구현한다.

예를 들어 다음 형태를 고려한다.

create_storage_service(settings)

동작:

DB_BACKEND=postgres
→ PostgresService 생성

DB_BACKEND=cassandra
→ CassandraService 생성

기존 설계를 기준으로 가장 적절한 위치와 이름을 결정한다.

PostgresService 내부에 Cassandra 조건문을 추가하는 구조는 피한다.

기존 PostgreSQL 직접 생성 코드는 최대한 유지하고, 실제 조립 지점에 최소한의 변경만 수행한다.

## 3. Composition 통합

app/composition.py의 실제 PostgresService 생성 지점을 Factory 호출로 변경한다.

기존 변수명이나 함수명을 변경할 필요가 있는지 먼저 판단한다.

필요하다면 _init_postgres를 _init_storage 등으로 최소한 변경한다.

다음은 반드시 유지한다.

- _persist_points
- _persisted_publish
- _ingest_point
- ShardedSaver
- BatchedSaver
- Gateway Ingress
- Vantiq Ingress
- Generate Mode
- verified-forward 동작

PostgresService와 CassandraService가 동일한 공통 서비스 계약을 구현하므로 하류 호출자가 DB 종류를 알 필요가 없어야 한다.

## 4. 선택된 Backend만 초기화

다음 조건을 만족시킨다.

DB_BACKEND=postgres인 경우:

- PostgresService 생성
- PostgresClient 생성
- PostgreSQL Manager 초기화
- Cassandra 연결 생성 금지

DB_BACKEND=cassandra인 경우:

- CassandraService 생성
- CassandraClient 생성
- Cassandra SchemaManager 초기화
- PostgreSQL Pool 생성 금지
- PostgreSQL Admin Connection 생성 금지

선택하지 않은 DB의 connection lifecycle이나 initialization에 부작용이 없어야 한다.

## 5. 환경설정 문서

.env.example 및 기존 설정 문서를 업데이트한다.

실제 사용자의 .env와 비밀번호 등 기존 비밀정보는 임의로 덮어쓰지 않는다.

두 Backend를 전환하는 데 필요한 환경변수와 사용법을 문서화한다.

## 6. 테스트

다음 테스트를 추가한다.

- DB_BACKEND=postgres → PostgresService 선택
- DB_BACKEND=cassandra → CassandraService 선택
- DB_BACKEND 미설정 → PostgresService 선택
- 잘못된 Backend 값 → 명확한 설정 오류
- Cassandra 모드에서 PostgreSQL 초기화가 실행되지 않음
- PostgreSQL 모드에서 Cassandra 초기화가 실행되지 않음
- Factory가 반환한 객체의 공통 인터페이스 확인
- Composition 정상 초기화 및 종료

## 제한 사항

- PostgreSQL 구현을 Cassandra 구현에 맞추려고 재설계하지 않는다.
- composition.py의 데이터 수신 및 전달 흐름은 변경하지 않는다.
- DB 선택을 위한 설정과 Factory에 필요한 최소한의 구조만 추가한다.
- 기존 테스트와 환경변수 이름을 깨뜨리지 않는다.

## 결과물

- DB Backend Factory
- Settings 변경
- Composition 통합
- .env.example 업데이트
- 관련 테스트
- docs/cassandra-migration/05-backend-selection.md

완료 후 다음 두 가지 실행 방식과 필요한 설정을 명확하게 설명한다.

DB_BACKEND=postgres
DB_BACKEND=cassandra
