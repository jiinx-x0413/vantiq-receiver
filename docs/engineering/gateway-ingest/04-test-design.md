# 04 — Gateway Ingest Test Design (test-first, RED baseline)

- 상태: 테스트만 작성, 운영 코드(`app/`) 수정 없음. `03-design-review.md`는 디스크에 존재하지 않음을 확인 — 본 문서는 02 설계 + interrogate 검증 rerun을 근거로 한다.
- 원칙: TDD skill 준수. 각 테스트는 의도된 동작을 인코딩하고, 구현 전 실패(RED)를 확인했다. 실패 이유가 의도와 다르면 테스트를 고쳤다(아래 H-1건). 존재하지 않는 모듈은 함수 내부 lazy import로 collection-error가 아니라 개별 FAIL이 되게 했다(기존 `test_config.py` 패턴과 동일).

## 1. 작성한 테스트 파일 목록

| 파일 | 영역 | 테스트 수 | 현재 |
|---|---|---|---|
| `tests/test_gateway_settings.py` | A. Settings/DATA_SOURCE | 5 | RED 5 |
| `tests/test_gateway_normalize.py` | B. Normalizer/opcua_json | 13 | RED 12, PASS 1 |
| `tests/test_gateway_sequence.py` | C. Sequence/epoch/dedup | 6 | RED 5, PASS 1 |
| `tests/test_gateway_kafka.py` | D. Kafka adapter (mock) | 5 | RED 5 |
| `tests/test_gateway_mqtt.py` | E. MQTT adapter (mock) | 4 | RED 4 |
| `tests/test_gateway_rest.py` | F. REST receiver (TestClient) | 6 | RED 6 |
| `tests/test_gateway_pipeline.py` | G. 공통 pipeline/backpressure/shutdown | 5 | RED 4, PASS 1 |
| `tests/test_gateway_generate_regression.py` | H. Generate 회귀 가드레일 | 5 | PASS 5 |
| 합계 | | 49 | RED 41, PASS 8 |

## 2. 테스트 대상 기능

- A: `DATA_SOURCE` 기본값 `generate`, 명시 `generate`/`gateway` 수락, 오값·빈값 기동 전 검출.
- B: 8필드 매핑, Good/Bad/Uncertain + 미지→UNCERTAIN, null 거부, `false`/`0` 생존, 필수누락·타입오류 거부, timestamp 파싱, 미지원 dialect 거부, 장비ID regex, hint/body 불일치 거부, Isaac validator 관통.
- C: relay 자체 seq 0~, sender SEQ 무시, per-stream 독립, 동일내용 2회→발행 1회(리뷰 F8 수정 순서), 재시작 epoch 분리, `_read_or_init_epoch` 공유.
- D: 15 topics, 45 partitions 명시 `assign` (subscribe 금지), key/dialect 추출, poison 격리. offset-latest+seek, auto-create-off, commit-after-submit, pause/resume은 mock 경계까지만 (브로커 없이).
- E: 5-segment 토픽(리뷰 F6), 8종 전수 파싱, QoS1 재전달 1회 발행, drop-oldest 비블로킹.
- F: 2xx 쾌속수신, path regex 400, hint불일치/null은 202+펌프스킵(설계결정 고정), full→429, oversize→413.
- G: 3어댑터 단일 sink 수렴, `_ingest_point(self, point)` 시그니처 고정, `K=floor(depth×fraction)` + fraction 0/>1 fail-fast, `submit=put_nowait` 전용, stop시 drain.
- H: facade/pump/transport/TelemetryPoint/무gateway패키지 현상태 고정 (구현 후 분기 테스트로 교체 예정 1건 포함).

## 3. 테스트 데이터 및 fixture

- opcua fixture는 `sender-config.yaml` `dialects.opcua_json.template`와 키 집합이 동일함을 `test_sender_template_shape_matches`가 강제한다 (임의 fixture를 실제 데이터라 주장하지 않기 위한 장치). 값: `CMP_001/cmp_polisher/platen_speed_rpm/90.0/rpm/2026-10-31T00:00:00.100Z/Good`, sender `MessageId`는 UUID 자리표시자이며 relay가 무시함을 테스트한다.
- MQTT 토픽 8종은 `sender-config.yaml` equipment 대표값에서 렌더링 (하드코딩 아님).
- Kafka 15 topics는 zones 렌더링으로 도출; 45 partitions는 설계 상수이므로 테스트가 45·15·무중복을 강제한다 (브로커 실측 전이므로 RED 상태가 "가정"임을 드러낸다).
- 외부 broker 없음. Kafka=FakeConsumer(`assign` 기록), MQTT=mock message dict, REST=`fastapi.testclient.TestClient` in-memory. 시간은 고정값(`1_760_000_000_000`, `2026-10-31T00:00:00.100Z`), wall-clock·sleep 없음 (기존 conftest 결정성 원칙 준수).

## 4. 실행 명령

```powershell
# 신규 게이트웨이 테스트 전체 (RED baseline)
.venv\Scripts\python.exe -m pytest tests/test_gateway_settings.py tests/test_gateway_normalize.py tests/test_gateway_sequence.py tests/test_gateway_kafka.py tests/test_gateway_mqtt.py tests/test_gateway_rest.py tests/test_gateway_pipeline.py tests/test_gateway_generate_regression.py -q

# 기존 스위트 회귀 확인 (신규 파일이 기존에 영향 없는지)
.venv\Scripts\python.exe -m pytest tests/test_config.py tests/test_contract_wire.py tests/test_transport.py tests/test_telemetry.py tests/test_scheduler.py -q
```

## 5. 초기 테스트 결과

- 신규 49 중 RED 41 / PASS 8 (위 표).
- RED 사유 분류:
  - `AttributeError: 'Settings' object has no attribute 'data_source'` — 3건 (A 기본값/명시). 의도된 RED: 필드 미구현 (리뷰 F16).
  - `Failed: DID NOT RAISE` — 2건 (A 오값/빈값). 의도된 RED: `extra=ignore`로 오값이 삼켜짐을 증명 (리뷰 F16).
  - `ModuleNotFoundError: app.services.gateway_ingest.*` — 36건 (B 12, C 5, D 5, E 4, F 6, G 4). 의도된 RED: 패키지 미구현.
- PASS 8은 전부 가드레일/유효성 고정용: sender 템플릿 키일치, epoch 공유, `_ingest_point` 시그니처, H 5건. 구현 후에도 계속 PASS여야 한다.
- 기존 스위트: 위 5파일 41건 중 40 PASS + `test_transport.py::test_rps_limit_throttles` 1건 FAIL → 단독 재실행 시 PASS. wall-clock(`sleep 0.2`) 기반 기존 flake이며, 본 단계 prod 무변경이므로 신규 테스트와 무관함을 확인했다.

## 6. RED 항목과 실패 원인

| RED | 원인 | 구분 |
|---|---|---|
| A 5건 | `Settings.data_source` 미선언 + `extra=ignore` (오값 삼킴) | 운영 미구현 (리뷰 F16) |
| B 12건 | `gateway_ingest.dialects/types` 없음 | 운영 미구현 |
| C 5건 | `gateway_ingest.ingress_service` 없음 | 운영 미구현 |
| D 5건 | `gateway_ingest.config/adapters` 없음 | 운영 미구현 |
| E 4건 | `gateway_ingest.adapters` 없음 | 운영 미구현 |
| F 6건 | `gateway_ingest.router` 없음 | 운영 미구현 |
| G 4건 | `gateway_ingest.{ingress_service,config}` 없음 | 운영 미구현 |
| H-1건 수정됨 | `test_facade_and_pump_loop_still_exist`가 `"DataGenerationFacade" in startup` 직접언급을 가정했으나 실제는 `_build_facade` 간접호출 → 테스트를 `_build_facade or DataGenerationFacade`로 수정 (테스트 버그, 운영 아님). 수정 후 PASS 5/5 | 테스트 버그 (수정 완료) |

테스트 자체 오류와 운영 미구현은 위와 같이 구분된다. `DID NOT RAISE` 2건은 테스트 오류가 아니라 silent-ignore 버그의 증거이므로 유지한다.

## 7. 구현 완료 후 필요한 검증 항목

1. 신규 49건 전량 PASS + 기존 전체 스위트(`pytest tests/ -q`) PASS (flake 1건 제외하고 재실행으로 확인).
2. B 관통: `test_normalized_point_passes_isaac_validator`가 실제 `ingest.validate_ingest_envelope`를 통과 (Isaac 계약 drift 방지).
3. F8 순서 고정: `test_identical_redelivery_publishes_once` + `test_qos1_redelivery_collapses_to_one_publish`가 통과해야 seq-먼저 버그 재발이 아님.
4. F6 고정: `test_five_segment_topic_parsing` + `test_all_sender_mqtt_topics_parse` 8/8.
5. 브로커 실측 후: D의 45가정이 실제 `(topic,partition)` 조회와 일치하는지 별도 확인 (단위 테스트 범위를 넘으므로 통합 체크리스트로 이관).
6. `test_rps_limit_throttles` flake는 본 단계와 무관하나, 구현 단계에서 재발 시 격리 (timing 기반이므로 신규 테스트에 sleep 패턴을持ち込まないこと).

---

### NEXT STAGE HANDOFF

- 다음 단계는 `app/services/gateway_ingest/` 패키지(`types→dialects/normalize→ingress_service→adapters/router→config`)와 `Settings.data_source` 필드 추가를, 위 49 테스트를 통과시키는 순서로 구현한다. 순서를 권장한다: `types`+`dialects.opcua_json`(B 12건 해소) → `ingress_service` seq/dedup 리뷰수정순서(C+G 해소) → `Settings.data_source`(A 5건 해소) → `adapters/router`(D/E/F 해소).
- 테스트 계약 (구현이 지켜야 할 것): seq는 relay가 per-stream 0부터, `message_id=equip|signal|boot|seq`, sender SEQ 무시; dedup은 seq-mint 전 content 기준; unit 33자·hint불일치·null은 `GatewayError`로 펌프 전 거부; REST edge는 202/400/429/413 매핑 준수; `submit`은 `put_nowait` 전용; `K` 도출식과 fraction fail-fast; `_ingest_point(self, point)`·`TelemetryPoint`·transport 계약은 변경 금지.
- 미확정·범위밖 (테스트하지 않은 것): 실제 브로커 연결·45 partition 실측·offset seek 동작·MQTT 재연결·REST 인증·부하 수치. 이들은 단위 RED에 포함하지 않았고 통합 단계 체크리스트로 남긴다.
- 주의: `tests/test_gateway_generate_regression.py::test_gateway_branch_rule_documented_absent_today`는 gateway 패키지 부재를 고정한다 — 구현 시작 시 이 1건은 실패로 전환되는 것이 정상이며, 분기 테스트(`gateway`에서 facade 미생성)로 교체한다.
