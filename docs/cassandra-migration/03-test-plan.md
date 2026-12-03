# 03 — Test Plan: Cassandra Backend 선행 테스트

작성일: 2026-12-03. 테스트 코드만 추가했다. 프로덕션 코드는 변경하지 않았다.
근거 문서: `00-context.md`, `01-codebase-audit.md`, `02-architecture-design.md`.

## 1. 원칙

- 테스트를 먼저 작성한다 (TDD failing-before). 미구현 기능에 대한 실패는
  예상된 RED로 구분하고, 기존 기능의 실패는 즉시 원인을 기록한다.
- 기존 규칙을 따른다: `tests/test_*.py` 명명, 함수 내 lazy import
  (미구현 시 collection-error가 아니라 개별 실패), fake 주입, 결정적 실행
  (sleep/타이밍 의존 없음 — saver는 `flush_now()`/`drain()` 사용).
- CQL 문자열 스냅샷을 assert하지 않는다. 동작(저장/조회/검증/정책)만 고정한다.
- 실서버가 필요한 테스트는 `*_INTEGRATION=1` 게이트로 분리하고 기본 suite에서 skip한다.

## 2. 결과물 (신규 테스트 파일)

| 파일 | 범위 | 상태 |
|---|---|---|
| `tests/test_storage_contract.py` | Backend 공통 계약 8메서드+3프로퍼티, `SaveResult` 형태, factory `DB_BACKEND` 분기, saver backend-agnostic | 3 RED + 3 GREEN |
| `tests/test_cassandra_repository.py` | 저장, JSON 직렬화/복원(typed), batch 조회, batch_index 정렬, message_id 처리, 중복/재시도, 빈 batch, 최대 배치, 페이징, 부분 저장 감지 | 9 RED |
| `tests/test_cassandra_verified_forward.py` | 7개 verify 시나리오 + poison + fail-open + Cassandra 동시성/재시도 4건 | 5 GREEN (정책 하니스) + 6 RED |
| `tests/test_cassandra_backend_paths.py` | hot-path saver, generate seam, factory 선택, ingress 보호, fab.events 보호, 스키마 동결, NullWriter, PG 표면 회귀 | 1 RED + 7 GREEN |
| `tests/test_cassandra_integration.py` | 실서버 연결/종료, save/load roundtrip (`CASSANDRA_INTEGRATION=1` 게이트) | 2 SKIP |

신규 파일 실행 결과 (2026-12-03):

```text
19 failed, 15 passed, 2 skipped
```

- 19 failed 전건이 `ModuleNotFoundError: No module named
  'app.services.cassandra' | 'app.services.storage_protocol' |
  'app.services.storage_factory'` — 미구현 모듈 3건이 유일한 원인이다 (예상 RED).
- 15 passed는 기존 코드 위에서 도는 계약 베이스라인 + 정책 하니스 + 보호 테스트다.
- 2 skipped는 실서버 게이트로, 기존 `test_postgres_integration.py` 패턴과 동일하다.

## 3. Verified-forward 7 시나리오 매핑

| # | 시나리오 | 테스트 | 상태 |
|---|---|---|---|
| 1 | 저장 전건 정확히 재읽기 | `test_full_match_forwards_everything` (하니스) + `test_cassandra_full_match_roundtrip` | GREEN + RED |
| 2 | 일부 레코드 누락 | `test_missing_rows_are_not_forwarded_fail_closed` | GREEN (하니스) |
| 3 | 저장 결과가 요청과 다름 | `test_partial_write_detected_as_mismatch` (repo) + `test_cassandra_partial_load_returns_intersection` | RED |
| 4 | 잘못된 JSON 반환 | `test_cassandra_malformed_payload_raises_load_error` | RED |
| 5 | Read-back timeout | `test_load_timeout_drops_batch_fail_closed` | GREEN (하니스) |
| 6 | 일부만 저장 성공 | `_persist_fallback` 교집합 — `test_missing_rows_are_not_forwarded_fail_closed` 로 커버 | GREEN (하니스) |
| 7 | 중복/재시도 영향 | `test_same_batch_retry_is_idempotent`, `test_same_message_in_different_batch_is_skipped`, `test_cassandra_retry_same_batch_id_converges` | RED |

정책 assert:

- `allow_forward_without_db=false` (기본) → 검증 실패 시 미검증 값을 전달하지 않는다
  (`test_missing_rows_are_not_forwarded_fail_closed`,
  `test_load_timeout_drops_batch_fail_closed`).
- `allow_forward_without_db=true` → 원본 전달
  (`test_fail_open_forwards_originals_when_allowed`).
- 전체 실패 시 drop (`test_db_failure_drops_batch_and_counts` 상당 — 기존 PG 테스트가
  saver 레벨을 이미 커버하고, 하니스 테스트가 Cassandra 경로에 동일 기대를 고정한다).

## 4. 비정상/동시성/경로/보호 매핑

- Poison 1건 격리: `test_poison_point_does_not_sink_batch` (GREEN, 하니스) +
  repo `prepare_rows` 거부 `test_max_batch_size_rejected_at_prepare` (RED).
- 동시 Save batch 격리: `test_cassandra_concurrent_batches_do_not_mix` (RED).
- 동일 batch_id 재시도 정합성: `test_same_batch_retry_is_idempotent` (RED).
- 동시 Load 순서: `test_cassandra_concurrent_loads_keep_order` (RED).
- Timeout/재시도 무중복·무유실: 하니스 timeout/drop 테스트 (GREEN) + RED 4건.
- Hot-path (`ShardedSaver→BatchedSaver→prepare→persist→load→verified`):
  `test_hot_path_saver_returns_verified` (GREEN, fake storage).
- Generate (`_persist_points→save_and_load→verified`):
  `test_generate_pump_seam_returns_verified` (GREEN, fake storage).
- 보호 (전부 GREEN): gateway ingress 정규화/dedup, fab.events DB-free,
  `TelemetryPoint` 동결, `NullWriter`, PG 공개 표면 회귀.

## 5. Cassandra 테스트 환경

- 단위 테스트: `FakeCqlSession` 주입 (prepared-name + params + concurrent +
  단일 파티션 fetch). 실제 서버·드라이버 없이 실행된다.
  `cassandra-driver` 는 현재 미설치이므로 hard import하지 않는다.
  선택적 extra (`pip install .[cassandra]`) 로 추가하는 것은 구현 단계 작업이다.
- 통합 테스트: `CASSANDRA_INTEGRATION=1` 게이트. Docker 구성은 이미 존재한다
  (`docker/cassandra/docker-compose.yml`, `cassandra:5.0.4`, `relay-cassandra`,
  `localhost:9042`). 이번 단계에서 Docker 구성을 변경하지 않았다.
- 실행 명령:

```powershell
# 신규 테스트만
.venv\Scripts\python.exe -m pytest tests/test_storage_contract.py tests/test_cassandra_repository.py tests/test_cassandra_verified_forward.py tests/test_cassandra_backend_paths.py tests/test_cassandra_integration.py -q
# 전체 (measure 제외)
.venv\Scripts\python.exe -m pytest tests/ -q --ignore=tests/measure
# 실서버 (Cassandra 기동 후)
$env:CASSANDRA_INTEGRATION=1; .venv\Scripts\python.exe -m pytest tests/test_cassandra_integration.py -q
```

## 6. 전체 실행 결과 및 회귀 판정

```text
23 failed, 468 passed, 3 skipped (tests/, measure 제외)
```

- 23 failed = 19 예상 RED (신규, 미구현 모듈 3건이 유일 원인) + 4 기존 실패.
- 4 기존 실패는 clean tree (`git stash -u`) 에서도 동일하게 실패함을 확인했다.
  테스트 작성과 무관한 사전 존재 실패다:

```text
tests/test_cli_smoke.py::test_readme_exists_and_covers_contract
tests/test_postgres_hardening.py::test_nan_value_rejected_pre_write
tests/test_summary.py::test_summary_loop_logs_periodically
tests/test_summary.py::test_summary_loop_records_summary_rows_and_agg
```

- 3 skipped = `test_cassandra_integration` 2 + `test_postgres_integration` 1 (게이트 정상).
- 결론: 테스트 작성으로 인한 기존 기능 파손 없음. 프로덕션 코드 변경 없음
  (`git status` tracked 변경 없음).

## 7. 구현 단계로 넘기는 것

- RED 19건을 GREEN으로 바꾸는 것이 구현 완료의 정의다. 테스트 수정 없이
  `app/services/storage_protocol.py`, `app/services/storage_factory.py`,
  `app/services/cassandra/*` 를 채운다.
- 통합 테스트 2건은 `CASSANDRA_INTEGRATION=1` + 로컬 Cassandra에서 검증한다.
- 미확정 7항 (TTL, LWT 기본값, consistency, compaction, auth, max_batch,
  드라이버 선정)은 `02-architecture-design.md` 15절 참조. 테스트 기본값은
  초안값 (RF=1, `LOCAL_QUORUM` 상당, Leveled, dedup LWT on, TTL 30일)을 전제로 한다.
