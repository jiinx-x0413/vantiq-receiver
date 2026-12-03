# 07 — Final Review: Cassandra Backend 독립 리뷰와 수정 기록

작성일: 2026-12-03. 방법: arena 병렬 리뷰 3관점 + 교차 심사 1건.
판정과 합의하여 C1(데이터 정합성)을 베이스로 합성했다.

## 0. 리뷰 방식

- 러너 3명, 각자 다른 각도: C1 데이터 정합성·모델, C2 비동기·성능·리소스,
  C3 아키텍처 분리·회귀. 동일 원자료(코드·테스트·문서 00,01,02,03,04,06)를
  읽고 별도 경로에 보고서를 썼다.
- 교차 심사 1건이 루브릭(근거·심각도·범위·실행가능성·커버리지)으로 채점하고
  중복을 제거해 24개 고유 이슈(U1–U24)로 정리했다. 거짓 양성 0건.
  C3-F1 한 건만 CRITICAL에서 MAJOR로 강등했다
  (Protocol이 `-> dict`만 고정하므로 계약 파손이 입증되지 않음).
- 구현자 설계는 옳다고 가정하지 않았다. 전 선행 문서를 다시 읽고,
  각 지적을 코드와 테스트로 재확인한 것만 채택했다.

## 1. 발견한 문제 (심각도, 조건, 수정)

### BLOCKER 1건 — 수정 완료, 실서버 재검증

- U1. LWT 패소를 읽지 못함. 조건: 동일 message_id를 다른 batch_id로
  재전송하고 클러스터에서 경합이 발생. 구 코드의 `_is_applied`는
  dict `applied`와 `.applied` 속성만 보고, 드라이버의 `was_applied`
  (ResultSet)나 `[applied]` 컬럼(Row)을 보지 않았다. asyncio 브리지는
  Row 리스트를 돌려주므로 패소 claim이 승리로 읽혔다. 패자는 insert하고
  `stored`에 계수되어 verify를 통과했다. 중복 전달이다.
  수정: `was_applied`/`[applied]`/`applied`를 순서대로 확인하고,
  조건부 쓰기에서 신호가 없으면 미적용으로 판정한다(fail-closed).
  재검증: 단위 테스트 3건 추가(`was_applied` False/True, dict 양형,
  무신호 기본값) + 실서버 경합 테스트
  (`test_live_lwt_contention_second_writer_skipped`) 통과.

### CRITICAL 2건 — 수정 완료, 실서버 재검증

- U2. claim과 insert 사이 crash가 message_id를 영구 오염. 조건: claim
  LWT 승리 후 insert 전 crash. 구 코드는 같은 batch 소유 여부만 봤고
  dedup 승자를 읽지 않아, 재시도가 영원히 skip됐다(TTL 30일까지).
  수정: 패소 시 `sel_dedup`으로 승자를 읽는다. 승자가 own batch이면
  재insert로 수렴(orphan 복구 포함). 타 batch이면 skip한다.
  지원하지 않는 세션(FakeCqlSession 구버전)은 legacy 경로로 폴백한다.
  재검증: orphan 수렴 단위 테스트 + 실서버 재시도 수렴.
- U11. 드라이버 콜백이 외부 스레드에서 `Future.set_result` 직접 호출.
  조건: 실제 드라이버 부하. `call_soon_threadsafe`로 브리지 2곳을
  고쳤다. 재검증: 100건 동시 burst 실서버 테스트 통과.

### MAJOR — 수정 완료

- U3. claim 순차 실행. bounded-concurrent gather로 변경하고
  행-판정 매핑을 유지했다. 100건 burst로 검증했다.
- U4. 패소 행마다 전체 파티션 재읽기. contested batch당 1회 읽기로
  변경하고 집합으로 판정한다.
- U5. `sel_dedup` 데드 코드와 `dedup_lwt=false` 미구현. 승자 조회에
  `sel_dedup`을 사용하고, `dedup_lwt=false`는 plain upsert로 동작한다
  (health에 `dedup_mode`로 노출, 명시적 약화).
- U6. `CASSANDRA_CONSISTENCY` 미적용. BoundStatement에 레벨을 설정하고,
  허용 목록 외 값은 ValidationError로 실패시킨다.
- U7. config plumbing 누락 2건. `_coerce_config`에 consistency를,
  env 로더에 `CASSANDRA_RETRY_MAX_ATTEMPTS`를 추가했다.
- U8. retry가 영구 실패까지 재시도. Timeout/Unavailable/Connection만
  재시도하고, Save/Load/Validation은 즉시 정책으로 넘긴다.
- U12. executor 미종료와 경로별 누수. close가 executor를 닫고,
  no-loop close가 cluster까지 닫으며, `_ensure_ready` 실패가
  half-built client를 닫고, connect 실패가 cluster를 닫는다.
- U13. per-call 세마포어. 공유 세마포어로 통일했다(중첩 획득 없음).
- U14. rate limiter 이중 과금. 호출 진입 1회로 통일했다.
- U15. saver poison seam이 Cassandra를 못 잡음. PG `batch_saver`의
  except를 `*ValidationError` 덕타이핑으로 넓혔다. PG 로직 변경 없음.
  테스트 1건 추가 (`test_foreign_validation_error_still_isolates_poison`).
- U18. health shape 불일치. healthy에 `initialized: True`를 포함하고,
  keyspace/consistency/dedup_mode/dedup_ttl_days를 함께 노출한다.
  통합 테스트 assertion을 subset 비교로 업데이트했다(사유 기록).

### MAJOR (latent) — 코드 수정 없이 문서·설계로 처리

- U6의 다중 노드 함의, U10 TTL, U14 미배선 limiter는 단일 노드 RF=1에서
  관측 불가이거나 비활성이다. health 노출(U18에 포함)과 문서화로 두었다.

### MINOR — 수정 완료

- U9. `raw_payloads` 무시. None이 아니면 ValidationError로 거부한다.
- U16. prepare race. miss 경로를 `_prep_lock`으로 감쌌다.
- U17. DDL이 공용 풀 사용. client executor로 `run_blocking`을 두어
  schema_manager가 사용한다. no-loop close 비대칭을 해소했다.
- U19. Protocol에 verified-forward 의미를 문서화했다.
- U20. `SaveResult` 구조 비교 원칙을 Protocol에 문서화했다.
- U21. requirements 주석을 정직하게 고쳤다(하드 의존 + lazy import).
- U22. 양쪽 `new_batch_id` 형식 테스트를 추가했다.
- U23. `prepare_rows` pre-init 허용을 Protocol에 문서화했다.
- U24. `limit` truncation은 현상 유지(정보성, 파티션 상한 존재).

## 2. 수정 내용 요약 (git diff)

Tracked 변경 3파일:

- `app/services/postgres/batch_saver.py` (+17/-1): U15 덕타이핑 seam.
  PG 로직 불변. 유일하게 허용한 postgres 측 변경이다.
- `requirements.txt` (+5): cassandra-driver를 하드 의존으로 명시하고
  lazy import를 주석에 적었다. extras 메커니즘이 없는 repo의 정직한 형태다.
- `tests/test_postgres_batch_saver.py` (+31): seam 테스트 1건.

나머지는 신규 파일뿐이다. composition·ingress·telemetry·transport·postgres
로직은 바이트 단위로 untouched다 (`git diff --stat` 확인).

## 3. 수정 후 테스트 결과

- 신규 Cassandra + 계약 테스트: factory RED 2건 제외 전원 통과.
  (`test_cassandra_repository` 12, verified-forward 11, contract 추가분 포함)
- 실서버 integration 4건 전부 통과 (connect, roundtrip, LWT 경합,
  100건 동시 burst). U1·U2·U11의 재검증이다.
- 전체 suite: `501 tests, 6 failed, 5 skipped → 490 passed`.
  실패 6건 = factory RED 2건(다음 단계) + 사전 존재 4건
  (cli_smoke 인코딩, nan_value, summary 2건 — clean tree 동일).
  스킵 5건 = 통합 게이트 4건 + PG 통합 1건.
- TDD 원칙대로, 수정 과정에서 live가 잡은 회귀 1건
  (verdict 리스트 vs Row)과 테스트의 고정 ID 오염 1건을 그 자리에서
  고치고 재실행으로 닫았다.

## 4. 잔여 위험

1. Backend 선택 미구현이 가장 큰 잔여물이다. factory RED 2건,
   `DB_BACKEND` 없음, composition PG 고정이 그대로다.
2. Live PG 검증 미수행. 5432 개방 포트의 소유자 미확인으로 쓰기 테스트를
   하지 않았다. PG 측은 fake 기반 101건 통과로만 커버된다.
3. `health_check` shape 변경은 새 계약이다. composition이 아직 쓰지 않아
   안전하나, factory 단계에서 shape assertion 테스트를 둬야 한다.
4. LWT off 경로, TTL 30일, consistency 기본값, compaction, auth는
   02 설계 15절의 미확정항 그대로다. 운영 지표 후 결정한다.
5. `test_rps_limit_throttles` flake 1회 (부하 의존, 격리·모듈 통과).
   이번 변경과 무관하나 재현 시 timing budget을 본다.
6. DeprecationWarning 1건 (드라이버 legacy execution parameters).
   동작 무영향이나 4.0 전에 profiles 방식으로 정리한다.

## 5. 최종 아키텍처 평가

분리는 지켰다. `cassandra/*`는 postgres를 import하지 않고, 외부에서
`cassandra`를 import하는 곳은 새 테스트뿐이다. 공통점은
`StorageService` Protocol 1곳뿐이며 CQL 흔적이 없다. 인터페이스는
깊다. verify·retry·lifecycle이 서비스 안에 산다. Repository는
5-verb 수준으로 좁게 유지됐다 (persist/fetch/ensure/ping/close).
이번 리뷰가 추가한 것은 그 좁음을 지키는 장치들이다.
공유 추상화를 늘리지 않고 각 backend 안에 고쳤다.

## 6. PostgreSQL 및 Cassandra 전환 방법 (현 상태 기준)

전환 스위치는 아직 없다. 현재 동작은 다음과 같다.

- 기본 실행은 PostgreSQL이다 (`RelayComposition._init_postgres`,
  `POSTGRES_ENABLED=1` + `POSTGRES_CONFIG_PATH`).
- Cassandra는 standalone으로만 쓴다. `CassandraService()`를 만들고
  `await initialize()` 한 뒤 `save/load/save_and_load`를 호출한다.
  composition seam(`_persist_points` 등)은 덕타이핑이라
  `comp._postgres` 자리에 그대로 꽂아 동작함을 실서버로 확인했다.
- 공장 단계가 끝나면 `DB_BACKEND={postgres|cassandra}` 1변수 전환과
  양쪽 config 사전 구성이 된다. `DB_BACKEND` 미설정은 postgres,
  오기입은 시작 실패가 될 예정이다. 전환해도 데이터는 옮겨가지 않는다.
  두 저장소는 독립이다.

## 7. 실제 PoC 성능 측정 시 주의 사항

- 속도 주장을 하지 않는다. 동일 부하·동일 데이터의 양쪽 비교가 먼저다.
- 측정 전에 `cassandra_save`/`cassandra_load` stage를 measurement에
  넣는다 (현재 PG stage만 있다).
- 조건을 고정하고 기록한다. 단일 PC, 로컬 컨테이너(healthy),
  RF=1, `LOCAL_QUORUM` (단일 노드라 ONE과 동등), keyspace `relay`,
  LeveledCompaction, dedup TTL 30일, LWT on.
- LWT on/off, `max_inflight`, 페이지 크기는 변수다. 기본값으로 측정한
  뒤에 바꾼다. BatchStatement는 기본 금지 유지, UNLOGGED 단일 파티션도
  측정 전에는 도입하지 않는다.
- retry storm 재현은 failure injection으로 한다. 영구 실패를 5회 재시도
  하던 구 동작은 이번에 고쳤으므로, 수정 전후를 나눠 측정한다.
