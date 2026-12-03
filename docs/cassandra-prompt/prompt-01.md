
/how

현재 프로젝트의 Relay Server에서 PostgreSQL 저장소를 Cassandra 저장소로 확장하려고 한다.

이번 작업에서는 절대로 먼저 코드를 수정하지 말고, 현재 코드베이스를 정밀 조사하라.

## 프로젝트의 핵심 동작

Relay Server는 verified-forward 구조다.

외부 Gateway 및 Vantiq Middleware에서 들어온 여러 JSON dialect를 TelemetryPoint로 정규화한다.

Telemetry 데이터의 처리 경로는 반드시 다음을 따른다.

TelemetryPoint
→ Save
→ 동일 batch_id로 Load
→ 저장 데이터와 요청 데이터 검증
→ 검증된 Load 결과만 IsaacSim으로 전달

저장된 데이터를 다시 읽어 IsaacSim으로 전달하는 것이 핵심 계약이다.

현재 PostgreSQL 구현은 다음 구조를 사용한다.

- PostgresService: 공개 진입점 및 생명주기 관리
- PostgresClient: asyncpg pool, 연결, semaphore, rate limiter, timeout
- TelemetryRepository: SQL 및 row 변환
- SchemaManager / DatabaseManager / ConnectionManager: PostgreSQL 관리
- BatchedSaver / ShardedSaver: hot-path 배치 처리
- composition.py: 의존성 생성과 전체 흐름 조립

주요 조사 대상:

- app/composition.py
- app/services/postgres/postgres_service.py
- app/services/postgres/clients/postgres_client.py
- app/services/postgres/repositories/telemetry_repository.py
- app/services/postgres/batch_saver.py
- app/services/postgres/managers/
- app/services/postgres/config/
- app/services/postgres/exceptions.py
- app/services/gateway_ingest/
- app/services/vantiq_ingest/service.py
- app/services/persistence/

## 조사 작업

1. 위 파일과 실제 import/call hierarchy를 추적한다.
2. PostgresService의 공개 메서드 시그니처와 반환 타입을 확인한다.
3. initialize, save, load, save_and_load, prepare_rows, persist_rows, health_check, close의 실제 동작을 추적한다.
4. PostgresService 생성부터 composition.py의 실제 주입 지점까지 전체 의존성 그래프를 작성한다.
5. PostgresClient와 TelemetryRepository 사이의 실제 호출 계약을 조사한다.
6. PostgreSQL에 종속된 SQL, asyncpg, DDL, 예외 처리, transaction, COPY, LIMIT/OFFSET 사용 위치를 모두 찾는다.
7. 실제 message_id 중복 방지, batch_id 재사용, batch_index 정렬, poison record 격리 정책을 확인한다.
8. hot-path와 generate 모드에서 Save/Load가 어떻게 다른지 확인한다.
9. allow_forward_without_db 설정의 실제 동작과 fail-open/fail-closed 정책을 확인한다.
10. PostgreSQL 외에 이벤트 및 Action 데이터가 저장되는 경로가 있는지 조사한다.
11. fab.events가 실제로 DB를 경유하지 않는지 확인하고 변경 금지 경로로 표시한다.
12. 기존 테스트, fixture, mock, Docker 구성, 의존성 관리 파일을 조사한다.
13. Cassandra 드라이버가 이미 설치되어 있는지, Python 버전과 비동기 처리 방식이 호환되는지 확인한다.
14. 현재 git diff와 working tree를 확인하고 기존 미커밋 변경 사항을 보존한다.

기존 설명에 나온 line number는 탐색을 위한 참고일 뿐이다. 실제 코드를 기준으로 판단하라.

## 결과물

다음 문서를 작성한다.

docs/cassandra-migration/00-context.md
docs/cassandra-migration/01-codebase-audit.md

반드시 포함할 항목:

- 실제 DB 호출 흐름
- 실제 클래스 및 메서드 관계
- 파일별 역할과 수정 후보
- PostgreSQL 종속 항목 전체 목록
- Save/Load 계약 및 예외 동작
- 실제 영속화 대상 데이터 목록
- 이벤트 및 Action 데이터의 현재 저장 경로
- 기존 테스트 및 실행 명령
- Cassandra 전환 시 예상되는 변경 지점
- 확인되지 않은 사항 및 위험 요소

## 제한 사항

- 실제 구현 코드는 수정하지 않는다.
- 기존 PostgreSQL 코드를 리팩터링하지 않는다.
- 불필요한 추상화나 Protocol을 미리 만들지 않는다.
- 코드에서 확인하지 못한 사항은 추측하지 말고 미확인으로 기록한다.

작업 완료 후 조사 내용을 요약하고 다음 단계에서 반드시 읽어야 할 문서 경로를 알려준다.
