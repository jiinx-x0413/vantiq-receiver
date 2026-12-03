
/arena

Cassandra Backend 추가 작업 전체를 독립적인 관점에서 검토하라.

이 단계에서는 구현자가 작성한 설계를 무조건 옳다고 가정하지 않는다.

실제 코드와 테스트 결과를 기준으로 문제를 찾아라.

다음 문서를 모두 확인한다.

- docs/cassandra-migration/00-context.md
- docs/cassandra-migration/01-codebase-audit.md
- docs/cassandra-migration/02-architecture-design.md
- docs/cassandra-migration/03-test-plan.md
- docs/cassandra-migration/04-cassandra-implementation.md
- docs/cassandra-migration/05-backend-selection.md
- docs/cassandra-migration/06-integration-validation.md

## 1. 아키텍처 검토

- PostgreSQL과 Cassandra가 올바르게 분리되어 있는가?
- Backend 공통 인터페이스가 불필요하게 복잡하지 않은가?
- Cassandra 구현이 PostgreSQL 구현에 종속되어 있지 않은가?
- Repository와 Client의 책임이 분리되어 있는가?
- Factory가 선택된 Backend만 초기화하는가?
- composition.py의 변경이 최소한인가?

## 2. 데이터 정합성

가장 중요하다.

- Save 완료 전에 Load를 실행하지 않는가?
- 일부 쓰기가 실패했는데 전체 batch 성공으로 판단하지 않는가?
- Read-back 결과가 요청한 데이터와 동일한지 정확히 확인하는가?
- batch_id 간 데이터가 섞일 가능성이 없는가?
- batch_index 순서가 안정적인가?
- JSON 복원 과정에서 타입 또는 필드 손실이 없는가?
- 동일 message_id 재시도 시 데이터가 중복되거나 덮어써지는 문제가 없는가?
- LWT 및 멱등성 정책이 실제 보장 범위와 일치하는가?
- Consistency Level이 Read-after-write 검증에 적절한가?

## 3. Cassandra 데이터 모델

- Partition Key 설계가 실제 조회 패턴에 적합한가?
- 특정 파티션에 데이터가 과도하게 집중되지 않는가?
- batch_id 기반 파티션 크기가 합리적인가?
- 무제한으로 커지는 파티션이 존재하지 않는가?
- 조회할 때 불필요하게 여러 파티션을 읽지 않는가?
- 불필요한 COUNT(*) 또는 전체 스캔이 존재하지 않는가?
- LIMIT/OFFSET을 우회적으로 구현하면서 불필요한 전체 데이터를 읽지 않는가?
- Action/Event 데이터가 실제 조회 패턴에 맞게 모델링되어 있는가?

## 4. 비동기 처리 및 성능

- Event loop blocking 가능성
- Prepared Statement 재사용 여부
- 불필요한 Session 생성 여부
- 무제한 동시 쓰기 여부
- semaphore 및 rate limiter 적용 여부
- 메모리 증가 가능성
- Retry Storm 발생 가능성
- Timeout 중복 적용 및 과도한 대기
- Batch 크기에 따른 처리 병목
- Poison record 재시도 폭증 가능성

기존 Relay Server에서 발생했던 429 Retry Storm 및 7,000 signals/sec 환경의 FPS 저하 문제도 고려하여 분석한다.

## 5. 오류 및 리소스 관리

- Connection lifecycle
- Graceful shutdown
- 초기화 실패 후 정리
- Retry 가능한 예외와 영구 오류의 구분
- Partial write 이후 재시도
- 서버 연결 복구
- Pool 및 Session 누수
- 로그의 과도한 발생

## 6. 기존 기능 회귀

다음을 다시 확인한다.

- Gateway Ingress
- Vantiq Ingress
- Dialect Normalization
- Dedup-before-seq
- TelemetryPoint
- BatchedSaver
- ShardedSaver
- generate 모드
- fab.events 직접 전달
- NullWriter
- PostgreSQL 기본 실행 모드

DB 전환과 관계없는 부분이 불필요하게 변경되었다면 원인을 검토한다.

## 7. 리뷰 결과 처리

문제를 다음과 같이 분류한다.

- BLOCKER: 데이터 유실, 잘못된 전달, 심각한 정합성 오류
- CRITICAL: 특정 상황에서 verified-forward 계약 파괴
- MAJOR: 동시성, 성능, 복구 또는 리소스 문제
- MINOR: 유지보수성 및 문서 개선

BLOCKER와 CRITICAL은 반드시 수정하고 재검증한다.

MAJOR는 실제로 재현되거나 코드상 확실한 문제인 경우 수정한다.

단순 취향에 따른 리팩터링은 하지 않는다.

기존 PostgreSQL 구현을 불필요하게 변경하지 않는다.

## 결과물

docs/cassandra-migration/07-final-review.md

포함할 사항:

- 발견한 문제
- 심각도
- 발생 조건
- 수정 내용
- 수정 후 테스트 결과
- 잔여 위험
- 최종 아키텍처 평가
- PostgreSQL 및 Cassandra 전환 방법
- 실제 PoC 성능 측정 시 주의 사항

마지막으로 전체 git diff를 검토하고 불필요한 변경 사항이 없는지 확인한다.
