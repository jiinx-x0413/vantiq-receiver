# 00 — Context: Relay Server verified-forward와 Cassandra 확장의 전제

작성일: 2026-12-02. 코드 수정 없음. 아래 내용은 실제 코드를 읽고 기록한 것이다.
추측한 내용은 `01-codebase-audit.md`의 미확인 항목으로만 둔다.

## 1. 이 문서의 목적

PostgreSQL 저장소를 Cassandra 저장소로 확장하기 전, 현재 코드베이스가 실제로 어떻게
동작하는지 고정하는 것이 목적이다. 구현 설계나 코드 변경은 이 문서의 범위가 아니다.

다음 문서를 먼저 읽은 뒤 `01-codebase-audit.md`로 넘어간다.

- `docs/cassandra-migration/00-local-cassandra.md` — 로컬 Cassandra 서버 환경
  (이미지, Compose, 접속, 테스트 결과).
- `01-codebase-audit.md` — 실제 DB 호출 흐름, 클래스/메서드 관계, PG 종속 목록,
  Save/Load 계약, 영속화 대상, 테스트, 전환 시 변경 지점, 미확인/위험 요소.

## 2. 핵심 계약 (verified-forward)

Relay Server는 **검증-전달(verified-forward) 중계기**다.

```text
TelemetryPoint → Save → 동일 batch_id로 Load → 검증 → 검증된 Load 결과만 IsaacSim 전달
```

핵심은 "저장된 데이터를 다시 읽어 IsaacSim으로 전달하는 것"이다.
저장된 것과 읽힌 것이 다르면 전달하지 않는 것이 기본값(fail-closed)이다.
예외적으로 `allow_forward_without_db=true` 일 때만 원본을 그대로 전달한다 (fail-open).

## 3. 데이터 흐름 한 줄 요약

외부 Gateway (`kafka`/`mqtt`/`rest`)와 Vantiq Middleware (`kafka`/`mqtt`/`rest`)는
서로 다른 JSON dialect로 들어오지만, `GatewayIngressService` 한 곳에서
`TelemetryPoint` (불변 정식 타입)로 정규화된다. Vantiq telemetry lane은 이 ingress를
라이브러리처럼 재사용하므로, 두 입력은 같은 스키마로 같은 저장 seam을 탄다.

유일한 예외는 vantiq alarm (`fab.events`)이다. 이 경로는 DB를 거치지 않고
`VantiqEventSender → POST /api/events` 로 직행한다. **변경 금지 경로**로 취급한다.

Telemetry 저장 경로는 모드에 따라 두 갈래다.

- hot-path (gateway/vantiq 단건): `_persisted_publish → ShardedSaver/BatchedSaver → save/load → forward(verified)`.
- generate 모드 (펌프 배치): `_pump_loop → _persist_points → pg.save_and_load → forward(verified)`.

두 갈래 모두 `composition.py` 의 `_persist_points` / `_persisted_publish` /
`_ingest_point` 로 수렴한다.

## 4. PostgreSQL 모듈의 현재 구조

공개 진입점은 하나다.

- `PostgresService` (`app/services/postgres/postgres_service.py`):
  공개 진입점 및 생명주기 관리. 외부 코드는 이것만 호출한다.
- `PostgresClient` (`clients/postgres_client.py`):
  asyncpg pool 1개 소유. 연결, semaphore, rate limiter, timeout 담당. SQL을 모른다.
- `TelemetryRepository` (`repositories/telemetry_repository.py`):
  SQL 및 row 변환의 유일한 소유자.
- `SchemaManager` / `DatabaseManager` / `ConnectionManager` (`managers/`):
  PostgreSQL 관리 전담 (ensure-only DDL, DB 생성, 도달성 probe).
- `BatchedSaver` / `ShardedSaver` (`batch_saver.py`): hot-path 배치 처리.
- `composition.py`: 의존성 생성과 전체 흐름 조립.
  `PostgresService(config_path=...)` 를 만들고 `initialize()` 를 호출하는 곳은
  `RelayComposition._init_postgres` 한 곳이다.

정식 `DBClient` Protocol이나 `CassandraAdapter` 같은 파일은 존재하지 않는다.
교체 seam의 실체는 생성자 주입 2가지뿐이다.

1. `PostgresService(config, client_factory, admin_factory)` →
   `PostgresClient(config, pool_factory)` 로 이어지는 factory 체인.
2. admin 단발 연결을 `fetchval` 인터페이스로 감싸는 미니 어댑터
   `_FetchvalClient` (`postgres_service.py` 내부).

나머지는 `client: Any` 덕타이핑이다.

## 5. 이번 조사에서 하지 않은 것

- 실제 구현 코드를 수정하지 않았다.
- 기존 PostgreSQL 코드를 리팩터링하지 않았다.
- 불필요한 추상화나 Protocol을 미리 만들지 않았다.
- 코드에서 확인하지 못한 사항은 추측하지 않고 미확인으로 기록했다.

## 6. 다음 단계에서 반드시 읽을 문서

1. `docs/cassandra-migration/00-local-cassandra.md`
2. `docs/cassandra-migration/01-codebase-audit.md`
3. 실제 코드 (audit 문서의 파일 경로 표를 따라간다):
   `app/composition.py` (`_persist_points`, `_persisted_publish`, `_ingest_point`,
   `_init_postgres`), `app/services/postgres/postgres_service.py`,
   `repositories/telemetry_repository.py`, `clients/postgres_client.py`,
   `batch_saver.py`, `managers/`, `config/`, `exceptions.py`.
