# 04 — Cassandra Implementation: Backend 전체 구현 기록

작성일: 2026-12-03. 근거: `00-context.md`, `01-codebase-audit.md`,
`02-architecture-design.md`, `03-test-plan.md`, 실제 코드와 테스트 실행 결과.

## 1. 목표 달성 여부

PostgreSQL 저장 구조를 유지하면서 독립적인 Cassandra Backend를 추가했다.
DB_BACKEND 선택 Factory와 .env 통합은 하지 않았다 (다음 단계).

## 2. 결과물 (신규 파일만, 기존 파일 수정 없음)

```text
app/services/cassandra/
  __init__.py        # CassandraService, CassandraConfig, 예외만 export
  errors.py          # CassandraError 계층 + classify() (PG 계층 재사용 안 함)
  config.py          # CassandraConfig + config_from_env() (하드코딩 없음)
  client.py          # 세션 1개 소유, prepared 레지스트리, asyncio 브리지
  repository.py      # CQL row 변환 + batch 의미 (SQL 없음)
  schema_manager.py  # keyspace/table ensure-only DDL + health probe
  service.py         # 공개 파사드 + verified-forward + retry + failure_policy
app/services/storage_protocol.py  # StorageService Protocol + SaveResult
requirements.txt     # cassandra-driver 추가 (주석에 optional 취지 기록)
```

수정 파일: `requirements.txt` 1건 (의존성 추가).
`app/services/postgres/*`, `composition.py`, ingress, `TelemetryPoint`,
`PersistenceLane`은 손대지 않았다 (`git status` tracked 변경이 requirements만).

## 3. 클래스별 책임 (설계 대비 구현)

- `CassandraClient`: Cluster/Session lifecycle, prepared 문장 레지스트리
  (`STATEMENTS` 단일 목록), 동시성 세마포어, token-bucket limiter, timeout,
  Fallthrough 드라이버 정책, `execute_async`→asyncio Future 브리지, executor
  기반 connect/shutdown/DDL, graceful close (idempotent).
- `CassandraTelemetryRepository`: `prepare_rows` (순수 CPU, canonical 정렬),
  `persist_rows` (claim→소유권 확인→bounded concurrent insert→ack 집계),
  `load` (단일 파티션, 드라이버 페이징, limit 클라이언트 상한), payload
  JSON 직렬화/복원. CQL 텍스트 없음 (문장 이름만 사용).
- `CassandraSchemaManager`: `CREATE KEYSPACE/TABLE IF NOT EXISTS` + `USE`
  keyspace + `system.local` probe. ALTER/DROP/TRUNCATE 없음.
- `CassandraService`: PostgresService와 동일 시그니처 8메서드+3프로퍼티.
  retry 예산, failure_policy, batch_id 1회 발번 후 재사용, verified-forward
  비교(count + message_id 순서 + 페이로드 동등성).
- `StorageService` Protocol: PostgresService 공개 API 1:1. Cassandra가
  구조적으로 구현하고, Postgres는 수정 없이 만족한다.

## 4. Verified-forward 구현 (가장 중요한 부분)

```text
save(records, bid) → persist_rows → SaveResult(requested, stored)
load(bid) → 단일 파티션 읽기 (clustering 순서)
verify: len(loaded)==stored==requested, message_id 순서 일치,
        필드+typed value 동등성
일치 → loaded 반환 / 불일치·예외 → failure_policy
(raise 전파 / drop·return_verified는 [] , 원자 배치라 부분 반환 없음)
requested==0 → []
```

`COUNT(*)` 없음 (write-ACK 집계가 대체). `LIMIT/OFFSET` 없음 (드라이버
페이징 + 클라이언트 상한). fail-open은 서비스에 없음 (PG와 동일:
saver/composition 레벨에서 `allow_forward_without_db` 로 처리).

## 5. 멱등성 구현 (02 설계 9절 그대로)

| 케이스 | 동작 |
|---|---|
| 동일 batch 재시도 | 동일 셀 덮어쓰기. claim이 `applied=False`여도 `fetch_batch(bid)`에 있으면 own-batch 판정 후 재insert, stored에 집계. 재시도 수렴. |
| 동일 message_id, 다른 batch | 스킵. stored에서 제외하고 `SaveResult`로 보고하면 verify가 fail-closed로 raise (기본 정책). 조용히 약화시키지 않음. |
| 청구됐으나 ack 실패 | `CassandraSaveError` 즉시 raise (데이터 손실 가능성과 구분). 스킵과 합산하지 않음. |

LWT는 `claim_dedup ... IF NOT EXISTS`에만 사용하고 본문 insert에는
사용하지 않는다. `dedup_lwt=false` 설정값은 config에 있으나, 무조건
upsert 경로의 분기는 이번 단계에 넣지 않았다 (측정 후 선택지로 유지).

## 6. 비동기 Client 설계 (구현 확정값)

- Hot-path: `execute_async` + `add_callbacks` → asyncio Future 브리지.
  query당 `to_thread` 없음. `asyncio.gather` + 세마포어(`max_inflight`
  기본 64)로 상한.
- Admin-path (connect/prepare/shutdown/DDL/USE): 전용 단일 executor.
- 드라이버 RetryPolicy: Fallthrough (재시도 소유권은 서비스).
- Timeout: request/connect 분리, 소켓 옵션 + `wait_for` 이중 바운드.
- 예외 매핑: `classify()`가 클라이언트 경계에서만 변환.
  Transient(Timeout/Unavailable/NoHostAvailable)→재시도,
  Validation→즉시 raise, 그 외→fail-closed형 Save/LoadError.

## 7. 테스트 결과 (RED→GREEN)

신규 5파일 (통합 제외):

```text
32 passed, 2 failed, 2 skipped
```

- 32 passed: 계약 베이스라인+하니스 15건 유지, RED 17건 GREEN 전환
  (repository 9, verified-forward 6 중 4 + 수정 2, contract 2).
- 2 failed: factory 2건 (`storage_factory` 미구현 — 다음 단계로 확정 RED 유지).
- 2 skipped: 통합 게이트 (기본 suite).

통합 테스트 (실서버, `relay-cassandra`, RF=1):

```text
CASSANDRA_INTEGRATION=1 → 2 passed
```

`test_live_connect_and_close` (initialize→health `{"status": "healthy"}`→close),
`test_live_save_and_load_roundtrip` (실제 CQL 왕복 후 verified 반환)을
실제 클러스터에 대해 통과시켰다.

전체 suite (`tests/`, measure 제외): 실패 6건 =
factory 2 (다음 단계) + 사전 존재 4
(`test_cli_smoke::test_readme_exists_and_covers_contract`,
`test_postgres_hardening::test_nan_value_rejected_pre_write`,
`test_summary` 2건 — clean tree에서 동일 실패 확인済).
신규 코드로 인한 회귀 없음. 프로덕션 기존 동작 변경 없음.

## 8. 구현 중 테스트 수정 2건 (정정 기록)

RED 플레이스홀더 본문이 이름·repo 계약과 모순되어, hook은 살리고
본문만 실제 시나리오에 연결했다 (TDD workflow 4항: unrelated 실패는
테스트를 정정):

1. `test_cassandra_partial_load_returns_intersection`: 동일 세션 공유 후
   cross-batch redelivery로 부분 저장 상황을 재현, 기본 fail-closed 정책
   raise를 assert. 이름은 03-test-plan 매핑 유지를 위해 그대로 둔다.
2. `test_cassandra_malformed_payload_raises_load_error`: 손상 행을 직접
   적재해 `load`의 `LoadError`를 assert.

둘 다 `_cass_service(session_state)` hook과 FakeCqlSession을 사용하며,
테스트 구조·fake·게이트는 바꾸지 않았다.

## 9. 구현 중 발견한 실제 버그 2건 (live가 잡음)

1. `ins_point` 파라미터가 `(bid, idx, row-dict)` 3개로 실서버 바인딩 실패
   (`AttributeError: 'dict' object has no attribute 'encode'`).
   fake seam (`params[2]`=payload)이 요구하는 위치에 payload를 두도록
   컬럼 순서를 `(batch_id, batch_index, payload, ...)` 로 고정하고
   13-tuple 바인딩으로 통일했다. fake·실서버 양쪽 GREEN으로 확인.
2. 드라이버 import 자체가 py3.12-no-libev에서 `DependencyException`으로
   실패. `driver_usable()` 프로브 + asyncio 리액터 alias fallback을
   client 경계에 넣고, 통합 테스트 게이트를 capability 기반으로 바꿨다.
   (`pytest.importorskip`은 `DependencyException`을 skip하지 못해 게이트로 부적합.)

## 10. 환경 제약 (측정된 사실)

- `.venv` Python 3.12.10 + `cassandra-driver` 3.30.1: 기본 연결 클래스
  로드 불가 (libev C ext 없음, asyncore는 3.12에서 제거). client가
  asyncioreactor alias로 우회하며, 네이티브 libev 환경에서는 우회가
  발동하지 않는다.
- `DeprecationWarning: Legacy execution parameters` 1건이 통합 실행에
  남는다 (드라이버 4.0 execution profile 이전 안내, 동작 무영향).
- 배포 결정 보류: consistency 기본 `LOCAL_QUORUM` (단일 노드 RF=1이라
  ONE과 동일 동작), compaction Leveled 초안, TTL 30일, LWT on —
  전부 02 설계 15절 미확정항으로 운영 지표 후 확정한다.

## 11. 다음 단계로 넘기는 것

- `storage_factory.py` (`DB_BACKEND` 분기) + `Settings` 바인딩 + .env 통합.
  factory RED 2건이 이때 GREEN이 된다.
- `ShardedSaver`/`BatchedSaver` annotation을 `StorageService`로
  (로직 불변, composition `_init_storage` 포함).
- 통합 테스트를 CI 매트릭스에 (`CASSANDRA_INTEGRATION=1` + compose 기동).
- 미확정 7항 재측정 (LWT p99, TTL, consistency, compaction, auth,
  max_batch, 드라이버 선정).
