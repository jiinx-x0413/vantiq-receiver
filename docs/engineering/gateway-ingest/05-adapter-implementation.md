# 05 — Adapter Implementation (swarm result)

- 베이스 SHA: `78069e027f8875f5f1e9674493579cc2cfcedcb0`.
- 방식: 4-worker partition (A: contracts/normalize/seq, B: kafka, C: mqtt, D: rest) + integrator(시장: 본 에이전트) 조립. Worker 모델 라인(`pstack-models.mdc`)이 리포에 없어 기본값으로 대체하고, Task tool에 model/environment 파라미터가 없어 제너럴 서브에이전트로 수행했음을 기록한다.
- 디렉터리: task §3의 `app/services/ingest/`가 아니라 02 확정 구조인 `app/services/gateway_ingest/`를 사용했다 (04 테스트 계약이 `gateway_ingest.*` import에 고정되어 있기 때문). task §3의 역할별 분리 취지는 `adapters/{kafka,mqtt,rest}.py` 패키지 형태로 충족했다.

## 1. 구현한 모듈

| 파일 | Worker | 내용 |
|---|---|---|
| `app/services/gateway_ingest/__init__.py` | A | 공개 re-export |
| `app/services/gateway_ingest/types.py` | A | `RawGatewayMessage`, `NormalizedReading`, `GatewayError` 계층 |
| `app/services/gateway_ingest/normalize.py` | A | 순수 헬퍼 (regex, quality, value, timestamp) |
| `app/services/gateway_ingest/dialects.py` | A | `DialectStrategy` + 레지스트리 + `OpcuaJsonDialect` |
| `app/services/gateway_ingest/ingress_service.py` | A | `GatewayIngressService` + `SourceAdapter` |
| `app/services/gateway_ingest/config.py` | A | `KafkaRoutes`, `GatewaySettings.derive_maxsize`, `load_gateway_routes` |
| `app/services/gateway_ingest/adapters/__init__.py` | Integrator | 3 어댑터 re-export (`adapters.X` 접근용) |
| `app/services/gateway_ingest/adapters/kafka.py` | B | `KafkaIngestAdapter` (framing only) |
| `app/services/gateway_ingest/adapters/mqtt.py` | C | `MqttIngestAdapter` (5-segment, drop-oldest) |
| `app/services/gateway_ingest/adapters/rest.py` | D | `RestIngestAdapter` shim |
| `app/services/gateway_ingest/router.py` | D | `build_gateway_app` (202/400/429/413) |

## 2. 클래스별 책임

- `RawGatewayMessage`: 전송 framing 운반 (검증 전). 어댑터가 만들고 ingress가 소비한다.
- `OpcuaJsonDialect`: opcua 1종의 필드 매핑 전담. I/O·seq 없음.
- `normalize.py` 함수들: 정규식·값·시간·quality 순수 변환. 상태 없음.
- `GatewayIngressService`: queue + pump + dedup + seq + publish의 단일 소유자. pump가 유일한 `TelemetryPoint` 생성 경로.
- `Kafka/Mqtt/RestIngestAdapter`: framing → `RawGatewayMessage` → `submit()` 전용. 정규화·seq 금지.
- `gateway router`: HTTP 상태 매핑 전용 (202/400/429/413). 정규화는 pump에 위임.
- `GatewaySettings/load_gateway_routes`: bound 도출 + sender-config 렌더. 소켓 없음.

## 3. 인터페이스와 데이터 계약

- 진입: `RawGatewayMessage(dialect, equipment_id_hint, received_at_ms, payload: bytes)`.
- 정규화: `get_dialect(d).normalize(raw) -> NormalizedReading` (seq 없음).
- 시퀀싱: `TelemetryPoint(source="gateway", seq per-stream 0.., message_id=equip|signal|boot|seq)`.
- 에러: `GatewayError <- {NormalizeError, DialectUnsupported, IdMismatch, BackpressureFull}`.
- 어댑터 규약: `handle_record/handle_message/handle_post -> submit(raw)`; `BackpressureFull`은 Kafka에서 상위로 전파, MQTT에서 drop-oldest 카운트 후 흡수, REST에서 429로 매핑.
- 공통 sink: `publish(point)` (== `_ingest_point`). 어댑터는 transport를 import하지 않는다.

## 4. Normalizer 구현 결과

- `MessageId` 무시 (sender UUID), `EquipmentId` regex, `EquipmentType` 비어있지 않음, `Node.SignalId` regex, `Value None` 거부·`False`/`0` 생존, `EngineeringUnits` 32자 초과 거부(리뷰 F10: 길이검사를 코드에 포함), `SourceTimestamp` RFC3339 파싱·실패시 수신시각 대체, `StatusCode` Good/Bad/Uncertain→그대로·그외→UNCERTAIN, hint/body 불일치→`IdMismatch` 거부, 미지원 dialect→`DialectUnsupported`.
- `NodeId`는 검증·사용하지 않는다.

## 5. Kafka 구현 결과

- `load_gateway_routes`: Kafka 장비 zones 합집합 15종 → `fab.telemetry.{zone_lower}` 15 topics; partitions는 45-entry 명시 리스트 (토픽당 3, comm 15x3과 일치하는 provisioning default). `subscribe()` 없음.
- `KafkaIngestAdapter.__init__`에서 `consumer.assign(45)` 1회; `handle_record`는 key→hint, `schema-dialect` 헤더(없으면 opcua_json), JSON 파싱 실패 격리(`dropped_invalid`), `BackpressureFull` 상위로 전파 (pause/resume은 다음 단계 composition 소유).
- kafka 라이브러리 import 없음 (mock-consumer로 테스트). 실제 client 선정·seek·commit·auto-create-off는 다음 단계 과제 (리뷰 F4/F5 잔존).

## 6. MQTT 구현 결과

- 토픽은 FIVE 필드 `fab/{zone}/{type}/{id}/telemetry`로 파싱 (리뷰 F6: 설계문 "4 segments" 오기를 코드에서 수정). 8종 대표 토픽 전수 통과.
- dialect는 UserProperty `schema-dialect` (없으면 opcua_json). QoS1 재전달은 ingress content-dedup이 흡수 (어댑터는 그대로 전달).
- `BackpressureFull` → `dropped_oldest++` 후 정상 복귀 (브로커 콜백 비블로킹). paho import 없음.

## 7. REST 구현 결과

- `POST /api/v1/telemetry/{equipment_id}` in-process (8001). path regex 불일치→400, `max_body_bytes` 초과→413, JSON 파싱 실패→400, `BackpressureFull`→429+`Retry-After: 1`, 그외→202 `{"accepted": True}` (큐 수락 의미).
- hint/body 불일치·null value는 edge에서 202 후 pump 스킵+카운트 (설계 결정 유지, 리뷰 F9의 silent-drop 특성과 함께 다음 단계 관측 과제로 이관).

## 8. Sequence 및 중복 처리

- 리뷰 F8 수정 순서 적용: dedup-BEFORE-seq. content key `(dialect, hint, payload)`가 `_seen_content`(OrderedDict LRU 200k)에 있으면 seq를 소비하지 않고 종료. 동일 재전달 2회→발행 1회 테스트로 고정.
- per-stream `seq 0..`, `message_id=equip|signal|boot|seq`, `boot=_read_or_init_epoch` 공유 파일 (gateway 전용 epoch 없음). sender SEQ 무시.
- `stop()`은 pump cancel 후 잔여 큐를 동기 drain (무손실). `publish` 예외는 카운트 후 계속.

## 9. 테스트 결과

```
신규 49 중 44 PASS / 5 RED (전체: FAILED 5, gateway_ingest 관련 44 통과)
RED 5 = tests/test_gateway_settings.py 전량 (Settings.data_source 미구현)
  - AttributeError 3 + DID NOT RAISE 2 (extra=ignore로 오값 삼킴 증명)
  - 본 단계 범위밖 (Settings·composition 분기는 다음 단계) 이므로 의도된 RED로 유지
PASS: B 13, C 6, D 5, E 4, F 6, G 5, H 5 (H-1건은 패키지 존재 전제로 전이 수정, 사유 본문 기록)
기존 스위트: test_cli_smoke 1건 FAIL은 clean-tree에서도 재현되는 cp949 pre-existing flake (본 변경 무관)
금지파일 diff: app/composition.py, app/core/config.py, data_generation/, transport/, telemetry/, main.py 모두 untouched (git diff empty 확인)
```

## 10. 남은 통합 작업

1. `Settings.data_source` + composition `DATA_SOURCE` 분기 (A 테스트 5건이 RED로 대기 중).
2. 실제 Kafka/MQTT client 선정·의존성 추가, seek/commit/pause·재연결·`fab/#` 재구독 (F4/F5 잔존).
3. 45 partition 실측 대조 (현재 15x3 provisioning default).
4. REST 관측: 202-후-스킵 카운터 노출 (F9), path-400 게이트는 실토픽에 vacuous이므로 유지하되 문서화.
5. Isaac exact-second watermark(string 비교) 이슈 F12는 relay 밖이므로 통합 테스트에서 재확인.
6. `fraction`·`dedup_cap` 수치 부하 확정 (F15).

## 11. 변경 파일 목록

- 신규: `app/services/gateway_ingest/` 11 files (§1 표).
- 테스트: `tests/test_gateway_*.py` 8 files (구현 단계에서 B–H, A는 다음 단계용 RED 유지).
- 전이 수정 1건: `tests/test_gateway_generate_regression.py::test_gateway_branch_rule_documented_absent_today` — 패키지 부재 고정을 존재 고정으로 전환 (04 HANDOFF 예고 + Worker A 지적). 운영 코드 변경 없음.
- 금지파일 변경: 없음.

---

### NEXT STAGE HANDOFF

- 다음 단계는 `Settings.data_source: Literal[generate,gateway]` + `load()` fail-fast + composition `startup/shutdown` 분기 (facade 생성금지·pump 미생성·ingress/adapters 생명주기·TransportService 분기밖 유지·gateway 409 규칙)만 구현한다. gateway 패키지 내부는 손대지 않는다.
- 진입 테스트: 현재 RED인 `tests/test_gateway_settings.py` 5건이 전량 PASS해야 한다. 그 외 44건은 계속 PASS (회귀).
- 통합 검증: `? DATA_SOURCE=ganeway` 기동 실패, `gateway`에서 facade 미생성, `generate`에서 gateway 미생성, 종료시 adapters→ingress→facade→transport-drain 순서.
- broker 실연결·seek·reconnect·부하는 본 단계 테스트 범위 밖이므로 통합 체크리스트로 별도 수행한다.
