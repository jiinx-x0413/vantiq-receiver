
/tdd

앞선 조사와 아키텍처 설계 결과를 읽고 Cassandra Backend 구현을 위한 테스트를 먼저 작성하라.

필수 입력 문서:

- docs/cassandra-migration/00-context.md
- docs/cassandra-migration/01-codebase-audit.md
- docs/cassandra-migration/02-architecture-design.md

## 핵심 원칙

테스트를 먼저 작성한다.

이번 단계에서는 테스트 코드만 추가하거나 수정한다. 실제 프로덕션 구현은 변경하지 않는다.

기존 프로젝트의 pytest fixture, mock, 테스트 디렉터리 및 명명 규칙을 따른다.

## 테스트 범위

### 1. Backend 공통 계약

PostgresService와 CassandraService가 동일한 서비스 계약을 만족하는지 검증할 공통 테스트를 설계한다.

- initialize
- save
- load
- save_and_load
- prepare_rows
- persist_rows
- health_check
- close

기존 PostgreSQL 테스트를 무리하게 공통화하지 말고 필요한 부분만 공통 계약 테스트로 추출한다.

### 2. Cassandra Repository

다음을 검증한다.

- TelemetryPoint 저장
- JSON payload 직렬화
- JSON payload 복원
- batch_id별 조회
- batch_index 정렬
- message_id 처리
- 중복 저장 및 재시도
- 빈 batch 처리
- 최대 배치 크기 처리
- 페이지 조회
- 부분 저장 및 부분 조회 감지

기존 데이터 모델에서 실제 사용하는 필드와 직렬화 규칙을 그대로 사용한다.

### 3. Verified-forward 계약

다음 시나리오를 반드시 테스트한다.

1. 저장한 모든 레코드를 정확하게 다시 읽은 경우
2. 일부 레코드가 누락된 경우
3. 저장 결과가 요청한 값과 다른 경우
4. 잘못된 JSON이 반환된 경우
5. Read-back 과정에서 timeout이 발생한 경우
6. 일부 레코드만 성공적으로 저장된 경우
7. 중복 저장 및 재시도로 인해 기존 데이터가 영향을 받는 경우

각 상황에서 기존 코드의 실제 fail-open/fail-closed 정책을 그대로 검증한다.

특히 allow_forward_without_db 설정이 false일 때 DB 검증이 실패하면 검증되지 않은 값을 IsaacSim으로 전달하지 않아야 한다.

기존 구현의 불일치 시 교집합 전달 정책과 전체 실패 시 drop 정책도 확인한다.

### 4. 비정상 데이터 및 동시성

- Poison record 한 건이 전체 batch를 실패시키지 않는지
- 동시 Save 요청에서 batch 간 데이터가 섞이지 않는지
- 동일 batch_id 재시도 시 정합성이 유지되는지
- 동시 Load에서 결과 순서가 유지되는지
- Timeout 및 retry 과정에서 중복 또는 유실이 없는지

### 5. 두 가지 처리 경로

다음 경로를 각각 검증한다.

Gateway/Vantiq hot-path:

ShardedSaver
→ BatchedSaver
→ prepare_rows
→ persist_rows
→ load
→ verified-forward

Generate 모드:

_pump_loop
→ _persist_points
→ save_and_load
→ verified-forward

양쪽 경로 모두 PostgreSQL/Cassandra 선택에 관계없이 같은 결과를 반환해야 한다.

### 6. 기존 경로 보호

- GatewayIngressService 동작 유지
- Vantiq Telemetry Ingress 동작 유지
- fab.events 알람 직행 경로 유지
- TelemetryPoint 스키마 유지
- 기존 PostgreSQL 회귀 테스트 유지
- NullWriter 동작 유지

### 7. Cassandra 테스트 환경

실제 Cassandra 서버가 없는 개발 환경에서도 단위 테스트가 실행될 수 있도록 Client 또는 Session을 주입하는 테스트 구조를 활용한다.

실제 Cassandra 서버가 필요한 테스트는 Integration Test로 분리한다.

기존 Docker 구성에 Cassandra가 있는지 먼저 확인한다. 없는 경우 무조건 Docker 구성을 변경하지 말고 선택적인 테스트 환경으로 설계한다.

## 결과물

- Cassandra 관련 테스트 코드
- 공통 Backend 계약 테스트
- 기존 PostgreSQL 회귀 테스트
- docs/cassandra-migration/03-test-plan.md

테스트 실행 결과를 기록한다.

아직 구현하지 않은 기능 때문에 실패하는 테스트는 예상된 RED 상태로 구분한다.

기존 PostgreSQL 기능이 테스트 작성만으로 깨졌다면 즉시 원인을 기록한다.

프로덕션 코드는 변경하지 않는다.
