# 05 — Backend Selection: DATABASE 하나로 전환한다

작성일: 2026-12-03 (DATABASE_ENABLED 통합으로 개정). 근거:
`00-context.md`, `02-architecture-design.md` 15절 미확정항의 factory 항목,
실제 코드와 테스트 실행 결과.

## 1. 사용법

`.env`에 두 줄이면 된다. 기본값은 DB 미사용이다.

```text
DATABASE=postgres
DATABASE_ENABLED=0
```

Cassandra로 전환하려면 두 값을 바꾼다. 코드 변경은 필요 없다.

```text
DATABASE=cassandra
DATABASE_ENABLED=1
```

`DATABASE_ENABLED=0` 이면 `DATABASE` 값과 관계없이 DB 로직을 흐름에서
생략한다. `=1` 일 때만 선택된 backend의 흐름을 탄다.
이 플래그는 구 `POSTGRES_ENABLED` 를 대체한다. 구 이름은 더 이상
읽지 않으므로, 기존에 `POSTGRES_ENABLED=1` 로 운영했다면
`DATABASE_ENABLED=1` 로 옮겨야 한다.

전환해도 데이터는 옮겨가지 않는다. 두 backend는 독립된 저장소다.

Cassandra JSON을 바꾸려면 경로를 지정한다 (비우면 bundled 기본값).

```text
CASSANDRA_CONFIG_PATH=
```

## 2. 선택 구조

- `Settings.database: Literal["postgres", "cassandra"] = "postgres"`.
  오기입은 시작 시 `Settings.load()` 가 즉시 실패한다.
- `app/services/storage_factory.py` 가 유일한 선택 지점이다.
  `create_storage_service(settings)` 는 선택된 backend 객체 하나를 만들고
  초기화하지 않는다. `DATABASE_ENABLED=0` 이면 backend와 관계없이 `None`
  을 돌려준다. 브랜치마다 해당 backend 모듈만 import 하므로,
  선택되지 않은 쪽은 import조차 되지 않는다.
- `RelayComposition._startup_storage(settings)` 가 factory 선택에 따라
  `_init_postgres` 또는 `_init_cassandra` 중 하나만 실행한다.
  `_init_postgres` 와 `_startup_postgres` 는 손대지 않았다.
  `_persist_points` / `_persisted_publish` / `_ingest_point`,
  `BatchedSaver` / `ShardedSaver` 는 덕타이핑으로 그대로 동작한다.

## 3. 검증 결과

`tests/test_storage_selection.py` 12건 전부 통과:

- postgres 선택, `DATABASE_ENABLED=0` 이면 backend와 관계없이 `None`,
  cassandra 선택.
- `DATABASE` 미설정 시 postgres 기본값.
- 오기입 시 `DATABASE=postgres|cassandra` 를 명시한 RuntimeError.
- 양쪽 서비스가 공통 계약 8메서드+3프로퍼티를 만족.
- `_startup_storage` 가 cassandra 모드에서 postgres 초기화를 호출하지
  않음, 반대도 마찬가지 (호출 기록 double로 확인).
- 오기입 시 init 도달 전 실패.
- `_init_cassandra` 가 CassandraService를 만들고 composition 슬롯에 꽂음.
- 별도 프로세스에서 postgres 모드는 cassandra 모듈 미import,
  cassandra 모드는 postgres 모듈 미import를 확인.

## 4. 미해결 항목 (다음 단계)

- `health()` 응답의 `"postgres"` 키 이름은 하위 호환을 위해 유지했다.
  언젠가 `"storage"` 로 바꾸려면 health router 테스트와 함께 바꾼다.
- `comp._postgres` 속성 이름도 같은 이유로 유지했다 (주석에 명시).
- factory RED 테스트 2건(test_storage_contract, test_cassandra_backend_paths
  내)은 전환 테스트 파일로 대체하고 해당 파일을 삭제했다.
  03-test-plan의 RED 정의는 이 문서로 종결된다.
