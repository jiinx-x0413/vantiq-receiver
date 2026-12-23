# vantiq-receiver — 5번 수신 프로그램 (2차 시험)

`vantiq-relayserver` 복제에서 출발한 5번 PC 수신기. 합성 생성·product 전송·범용
이벤트 판단을 제거하고, 2차 시험 사양서(PDF ver.0, 12/3 값모델 반영판)에 맞게
수신·판단·기록·제어 뼈대로 전환했다. 잘못 지운 파일은 relayserver에서 다시 복사하면 된다.

## 문서

- `MES Omniverse PoC — 2차 시험 5번 PC 구현 사양서 (JSFLUX).pdf` (전달본)
- 판단 참조: `app/services/receiver2/reference/` (bucket/refjudge/messages2/catalog2 원본)
- 규칙: `rules2/` (plan_hash `40239f17...e30496`)

## 동작 (사양서 절 번호)

- 시험1(1→5): 설비별 1초 묶기+판단, 처리부 단일 순서 (5절, 부록A)
- 시험2(1→3→5): 판단 없음. ①묶음 해석 + ②이벤트 즉시 전달 (6절)
- 화면: 1초 스냅샷 + 이벤트 즉시, USD prim 경로 (7절)
- 적재: 벌크, DB는 `DATABASE` 선택 (postgres/cassandra 별도 모듈) (8절)
- 기록: `RESULTS_DIR2/<RunId>/` JSONL (9절). 채점 입력 = events/bundles/run.json
- 측정: BuiltAt/ProcessedAt, db.jsonl, cpu.jsonl (10절)
- 제어: `127.0.0.1:8090` /run/start|end, /status. Ready/409/422 (11절)
- 채점 게이트: `judge2.py compare` 종료코드 0, 14개 항목 (12절)

## 실행

```bat
py -3.12 -m venv .venv
.venv\Scripts\python.exe -m pip install -r requirements.txt
copy .env.example .env
run.bat
```

`run.bat`은 `main.py`를 실행해 8080(시험1 REST)·8081(시험2 REST,
keep-alive 65s)·8090(제어)을 한 번에 열고 로그를 `results\receiver.log`에
남깁니다. Kafka/MQTT lane은 시험창의 `/run/start` 때 시험별로 열립니다.
현장은 `docs/runbook-field.md` 참조.

`.env`는 경로·비밀·포트만, 수치는 `configs/receiver2.json` (config-driven 유지).

## 구조

- `main.py` — FastAPI `vantiq-receiver` + health/run 라우터 + gateway 마운트
- `app/composition.py` — 배선만 (비즈니스 로직은 서비스 객체)
- `app/services/receiver2/service.py` — 입력큐 1개 + 처리부 1개, Test 분기
- `app/services/receiver2/control.py` — RunId/T0/TEnd 상태 기계
- `app/services/gateway_ingest/` — Kafka/MQTT/REST 수신 어댑터 (즉시 2xx)
- `app/services/vantiq_ingest/` — 3번 lane 수신 (sender 제거됨)
- `app/services/postgres/`, `app/services/cassandra/` — 별도 DB 모듈 (그대로)
- `app/services/measurement/`, `app/services/persistence/` — 그대로
- 제거됨: `data_generation/`, `telemetry/`, `event_generation/`, `event_delivery/`,
  `transport/`, `tests/`, `data/telemetry`, 합성 이벤트 라우터
