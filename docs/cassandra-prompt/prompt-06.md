
/tdd

PostgreSQL과 Cassandra Backend가 통합된 Relay Server의 전체 테스트 및 회귀 검증을 수행하라.

먼저 다음 문서를 읽는다.

- docs/cassandra-migration/00-context.md
- docs/cassandra-migration/01-codebase-audit.md
- docs/cassandra-migration/02-architecture-design.md
- docs/cassandra-migration/03-test-plan.md
- docs/cassandra-migration/04-cassandra-implementation.md
- docs/cassandra-migration/05-backend-selection.md

## 1. 기존 테스트 전체 실행

프로젝트의 기존 테스트 실행 명령을 확인한다.

기존 PostgreSQL 관련 테스트부터 실행하고 결과를 기록한다.

테스트 실패가 발생하면 다음을 구분한다.

- 기존부터 발생하던 실패
- Cassandra 추가로 발생한 회귀
- 테스트 환경 문제
- 실제 구현 오류

기존 테스트를 삭제하거나 skip 처리하여 통과시키지 않는다.

## 2. PostgreSQL 모드 검증

DB_BACKEND=postgres 조건으로 테스트한다.

검증 항목:

- 기존 initialize
- PostgreSQL 연결 및 종료
- 기존 SchemaManager
- save
- load
- save_and_load
- prepare_rows
- persist_rows
- batch_id 검증
- batch_index 정렬
- message_id 멱등성
- BatchedSaver / ShardedSaver
- generate 모드
- allow_forward_without_db
- fail-closed / fail-open
- poison record 처리

기존 PostgreSQL 결과가 이전과 동등해야 한다.

## 3. Cassandra 모드 검증

DB_BACKEND=cassandra 조건으로 테스트한다.

검증 항목:

- Cassandra 연결
- Keyspace 및 Schema 초기화
- Prepared Statement 재사용
- TelemetryPoint 저장
- 동일 batch_id Read-back
- payload 복원
- batch_index 정렬
- message_id 처리
- 부분 저장 감지
- Read-back 불일치 처리
- Timeout 및 Retry
- 동시 Save/Load
- Graceful shutdown

실제 Cassandra 서버가 있다면 Integration Test도 수행한다.

실제 서버가 없다면 Fake Session 단위 테스트 결과와 Integration Test 미수행 사실을 구분해서 기록한다.

## 4. 전체 데이터 흐름 검증

다음 두 경로를 각각 실행한다.

### Gateway/Vantiq hot-path

Gateway 또는 Vantiq
→ RawGatewayMessage
→ GatewayIngressService
→ TelemetryPoint
→ _persisted_publish
→ ShardedSaver
→ BatchedSaver
→ Selected Storage Backend
→ Read-back
→ 검증
→ IsaacSim Transport

### Generate Mode

Generate Facade
→ TelemetryPoint Batch
→ _persist_points
→ Selected Storage Backend.save_and_load
→ 검증
→ IsaacSim Transport

두 모드 모두 Backend 선택에 따라 정상 동작해야 한다.

## 5. 알람 경로 회귀 확인

fab.events는 현재 DB를 경유하지 않고 VantiqEventSender를 통해 /api/events로 직행한다.

이 경로가 Cassandra 추가 이후에도 동일한지 확인한다.

이벤트 및 Action 데이터의 별도 영속화 경로가 실제로 존재한다면 그 경로도 설계 문서에 정의된 계약을 기준으로 검증한다.

## 6. Backend 전환 테스트

다음 순서로 실행한다.

1. DB_BACKEND=postgres로 초기화
2. PostgreSQL 저장/로드 테스트
3. DB_BACKEND=cassandra로 변경
4. Cassandra 저장/로드 테스트
5. 다시 DB_BACKEND=postgres로 변경
6. PostgreSQL 재초기화 및 재검증

Backend 변경이 코드 수정 없이 설정만으로 가능한지 확인한다.

서로 다른 DB가 동시에 초기화되거나 사용되는 문제도 검사한다.

## 7. 데이터 동등성 검증

동일한 TelemetryPoint JSON 입력을 두 DB에 저장하고 각각 다시 읽는다.

비교 항목:

- message_id
- batch_id
- batch_index
- equipment_id
- sensor_id 및 실제 모델의 센서 식별 필드
- timestamp
- payload 전체
- 기타 TelemetryPoint의 모든 필드

JSON 객체의 key 순서 차이는 데이터 불일치로 취급하지 않되, 값의 손실이나 타입 변환은 허용하지 않는다.

## 8. 성능 측정 준비

이번 단계에서 Cassandra가 더 빠르다고 결론 내리지 않는다.

동일 데이터와 동일한 부하를 두 Backend에 전달할 수 있도록 다음 측정 항목의 수집 가능 여부를 확인한다.

- Save latency
- Load latency
- Save + Load total latency
- Throughput
- Batch size
- Concurrent requests
- 실패 및 재시도 횟수
- CPU
- Memory
- DB 저장 및 검증 소요 시간

단일 PC에서 측정하는 환경과 Replication Factor, Consistency Level 등의 조건을 기록한다.

## 결과물

docs/cassandra-migration/06-integration-validation.md

포함할 사항:

- 실행한 테스트 명령
- PostgreSQL 테스트 결과
- Cassandra 테스트 결과
- Integration Test 수행 여부
- 데이터 동등성 결과
- Backend 전환 결과
- 실패 및 수정 사항
- 성능 측정 준비 상태
- 미해결 항목

실패가 있다면 원인을 해결하고 관련 테스트를 다시 실행한다.

근거가 없는 성능 개선 주장이나 테스트 성공 주장을 하지 않는다.
