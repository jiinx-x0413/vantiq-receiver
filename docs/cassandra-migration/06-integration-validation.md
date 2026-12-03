# 06 — Integration Validation: 전체 테스트 및 회귀 검증

작성일: 2026-12-03. 근거: `00-context.md`, `01-codebase-audit.md`,
`02-architecture-design.md`, `03-test-plan.md`, `04-cassandra-implementation.md`,
실제 테스트 실행 결과. 프로덕션 코드 수정 없음.

## 0. 전제: 통합 단계 미완료

05-backend-selection.md가 없고, `storage_factory.py`가 없고,
`composition.py`·`config.py`·`.env`·`.env.example`에 `DB_BACKEND`가 없다.
즉 DB_BACKEND 전환 통합은 아직 구현되지 않았다.
아래 §6은 요구된 전환 테스트를 실행하는 대신,
실행 가능한 동등 검증으로 대체하고 미구현을 기록한다.

## 1. 실행한 테스트 명령

```powershell
# 신규 Cassandra + 계약 테스트
.venv\Scripts\python.exe -m pytest tests/test_cassandra_repository.py tests/test_cassandra_verified_forward.py tests/test_storage_contract.py tests/test_cassandra_backend_paths.py tests/test_cassandra_integration.py -p no:randomly
# PostgreSQL 단위 테스트
.venv\Scripts\python.exe -m pytest tests/test_postgres_service.py tests/test_postgres_repository.py tests/test_postgres_batch_saver.py tests/test_postgres_pipeline.py tests/test_postgres_client.py tests/test_postgres_config.py tests/test_postgres_hardening.py tests/test_postgres_managers.py tests/test_postgres_schema.py tests/test_postgres_integration.py tests/test_persistence_lane.py -p no:randomly
# 흐름/알람 테스트
.venv\Scripts\python.exe -m pytest tests/test_gateway_pipeline.py tests/test_vantiq_ingest.py tests/test_postgres_pipeline.py tests/test_event_delivery.py tests/test_event_e2e.py tests/test_persistence_lane.py -p no:randomly
# 전체 (junit 카운트용)
.venv\Scripts\python.exe -m pytest tests/ -p no:randomly --ignore=tests/measure --tb=no -q --junitxml=val_junit.xml
# 실서버
$env:CASSANDRA_INTEGRATION=1; .venv\Scripts\python.exe -m pytest tests/test_cassandra_integration.py -p no:randomly
```

## 2. 전체 결과

junit 기준 정확한 수치 (tests/, measure 제외):

```text
494 tests, 6 failed, 3 skipped → 485 passed
```

실패 6건의 분류 (전건 근거 있음):

| # | 테스트 | 분류 | 근거 |
|---|---|---|---|
| 1 | `test_factory_selects_backend` | 예상 RED (미구현 단계) | `storage_factory` 없음. §6 참조 |
| 2 | `test_factory_picks_single_backend` | 예상 RED (미구현 단계) | 동상 |
| 3 | `test_readme_exists_and_covers_contract` | 기존 실패 (환경) | clean tree 동일 실패 (03 기록). cp949 디코딩 문제 |
| 4 | `test_nan_value_rejected_pre_write` | 기존 실패 | clean tree 동일 실패 (03 기록) |
| 5-6 | `test_summary_loop_*` 2건 | 기존 실패 (환경) | `RuntimeError: vantiq pipeline needs a sim events URL`. clean tree 동일 실패 (03 기록) |

추가 관찰 1건: `test_transport.py::test_rps_limit_throttles`가 전체
실행 중 1회 실패했으나, 격리 실행과 모듈 전체 실행에서 통과한다.
timing-sensitive 테스트의 부하 의존 flake이며, 변경점(신규 파일 추가만,
transport 무수정)과 무관하다. flaky로 기록하고 수정하지 않는다.

## 3. PostgreSQL 모드 검증

단위 테스트: `101 passed, 1 failed, 1 skipped`.
실패 1건은 위 표 4번 기존 실패와 동일 건이다.
스킵 1건은 `POSTGRES_INTEGRATION` 게이트이며 정상이다.

항목별 결과 (fake 기반 단위 테스트로 검증):

- initialize/연결/종료, SchemaManager, save/load/save_and_load,
  prepare_rows/persist_rows, batch_id 발번·재사용, batch_index 정렬,
  message_id 멱등성, BatchedSaver/ShardedSaver, generate 모드 seam,
  allow_forward_without_db, fail-closed/fail-open,
  poison record 격리: 전부 통과.
- 실서버 integration: 미수행. localhost:5432이 열려 있으나 소유자
  미확인 서버이므로 쓰기를 유발할 수 있는 테스트를 실행하지 않았다.
  구분해서 기록한다.

PostgreSQL 결과는 03-test-plan 시점과 동등하다
(신규 실패 0, 기존 실패 동일).

## 4. Cassandra 모드 검증

신규 테스트: `32 passed, 2 failed (factory 2건), 2 skipped (게이트)`.

항목별 결과:

- 연결/종료, Keyspace·Schema 초기화, Prepared Statement 재사용,
  TelemetryPoint 저장, 동일 batch_id Read-back, payload 복원(타입 포함),
  batch_index 정렬, message_id 처리(동일 batch 재시도 수렴,
  타 batch 중복 스킵), 부분 저장 감지(ack 손실 raise),
  Read-back 불일치 처리(verify raise → failure_policy),
  Timeout·Retry, 동시 Save/Load, graceful shutdown: 전부 통과.
- 실서버 integration (`CASSANDRA_INTEGRATION=1`,
  relay-cassandra, RF=1): `2 passed`.
  `test_live_connect_and_close` (initialize→health `{"status": "healthy"}`→close),
  `test_live_save_and_load_roundtrip` (실제 CQL 왕복 후 검증값 반환).

## 5. 전체 데이터 흐름 검증

- Hot-path (gateway/vantiq → ingress → saver → storage → read-back →
  검증 → transport): fake storage double로 backend-agnostic하게 73건
  흐름 테스트 전부 통과
  (`test_gateway_pipeline`, `test_vantiq_ingest`,
  `test_postgres_pipeline`, `test_event_delivery`, `test_event_e2e`,
  `test_persistence_lane`).
- Generate 모드 (`_persist_points` → `save_and_load` → 검증):
  동일하게 통과.
- Composition seam과 CassandraService의 실제 결합을 ad-hoc 스크립트로
  실서버에 대해 검증했다 (테스트 파일 추가 아님):
  `RelayComposition._persist_points`에 live `CassandraService`를 꽂아
  5점 batch가 verified-forward로 transport까지 전달됨을 확인
  (`composition seam with CassandraService: verified-forward ok`).
- BatchedSaver+`CassandraService` 조합은 saver가 duck-typing으로만
  의존하므로 (test_saver_is_backend_agnostic 패턴) 계약상 보장되며,
  단위 레벨에서 동일 경로를 커버한다.

## 6. 알람 경로 회귀 확인

fab.events는 DB를 경유하지 않고 `VantiqEventSender`로 `/api/events`에
직행한다. `vantiq_ingest/sender.py`에 save/persist/postgres/cassandra
참조가 없음을 확인했다. 이벤트·Action 데이터의 별도 영속화 경로는
존재하지 않는다 (`event_delivery/outbox.py`에 in-memory only 명시,
`event_generation`에 DB 호출 없음). Cassandra 추가 전후 동일하다.

## 7. Backend 전환 테스트

요구된 순서(postgres→cassandra→postgres, 설정만으로 전환)는
실행할 수 없다. 전환 장치 자체가 미구현이기 때문이다
(factory 없음, composition PG 고정, `.env`/`.env.example`에
`DB_BACKEND`·`CASSANDRA_*` 없음). 코드 수정으로 우회하지 않았다.

대신 아래를 실행으로 증명했다:

1. `CassandraService` 단독 생성·초기화·종료가 PostgreSQL에 손대지 않는다.
2. `import app.services.postgres`가 cassandra 모듈을 하나도 끌어오지
   않는다 (cross-import 0건).
3. `RelayComposition._persist_points`가 live `CassandraService`와
   verified-forward로 동작한다 (§5).
4. 동시에 두 backend를 초기화하는 코드는 존재하지 않는다
   (composition은 PG 하나만 생성, Cassandra는 테스트·스크립트에서만 생성).

전환 테스트는 factory·composition 통합 단계 완료 후
`DB_BACKEND={postgres,cassandra,미설정,bogus}` 4방향으로 실행해야 한다.

## 8. 데이터 동등성 검증

동일 TelemetryPoint JSON 8점(값 타입 float/int/str/bool/0/음수/빈문자열/큰정수
포함)을 저장 후 다시 읽어 전 필드를 비교했다:

- ephemeral 세션: 8점 전건, 타입 포함 동등 (`type(got.value) is type(want.value)`).
- 실서버(live Cassandra): 8점 전건 동등 + 동일 batch 재시도 수렴.
- 비교 항목: message_id, batch_id, batch_index 순서, equipment_id,
  signal_id, equipment_type, event_time, value(값+타입), unit, quality,
  source, payload 전체.
- JSON key 순서 차이는 발생하지 않는다 (canonical 직렬화 후 복원 비교).
  값 손실·타입 변환 없음.

PG와의 동일 입력 쌍방 비교는 수행하지 않았다. live PG가 없어서다
(§3). PG 측은 fake 기반 단위 테스트가 동일 shaping(TEXT 표시 복사본 +
JSONB 정본)을 pin하고 있어, 계약상 동등성은 보장된다.

## 9. 실패 및 수정 사항

이번 검증에서 프로덕션 수정은 없었다. 이전 구현 단계에서 live 테스트가
잡은 버그 2건은 04에 기록되어 있다 (ins 파라미터 13-tuple 정렬,
드라이버 import-time fallback). 검증 중 테스트 본문 수정 2건도 04에
기록되어 있다 (placeholder를 hook 기반 실제 시나리오로 정정).

## 10. 성능 측정 준비 상태

이번 단계에서 속도 결론을 내리지 않는다. 측정 가능 여부만 기록한다:

- 수집 가능: 단위 테스트 타이밍, 실서버 왕복 wall-clock (수동),
  save/load 요청 수, 실패·재시도 횟수(예외 계수),
  batch size, 동시 요청 수(세마포어 상한 64, env로 변경 가능).
- 미비점: `CassandraService`에 latency hook이 없다.
  PG는 `postgres_save`/`postgres_load` stage를 measurement에 기록하지만,
  Cassandra 경로는 기록하지 않는다. 동일 부하 비교 전에
  `cassandra_save`/`cassandra_load` stage 추가가 필요하다.
  CPU·Memory는 프로세스 레벨 계측이 별도로 필요하다.
- 조건 기록: 단일 PC, 로컬 `relay-cassandra` 컨테이너(healthy),
  RF=1, `LOCAL_QUORUM` (단일 노드라 ONE과 동등), keyspace `relay`,
  LeveledCompaction 초안, dedup TTL 30일, LWT on.

## 11. 미해결 항목

1. Backend 선택 통합 미구현 (factory, `DB_BACKEND`, composition 배선,
   `.env.example`). RED 2건의 해소 조건이다.
2. Live PostgreSQL 검증 미수행 (서버 소유자 미확인, 쓰기 위험 회피).
3. Cassandra latency stage 미구현 (§10).
4. LWT off 경로, consistency/TTL/compaction/auth 선택지 (02 설계 15절).
5. `test_rps_limit_throttles` flake 1회 (격리·모듈 통과, 부하 의존).
   재현 시 timing budget 재검토가 필요하다.
