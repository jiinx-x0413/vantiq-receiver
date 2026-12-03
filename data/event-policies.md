# Event Policies (Relay 공용 + Vantiq 공용)

## 파일 구조

이 문서는 설비별 이벤트 판단기준(YAML)을 탐색하기 위한 인덱스다.
`sendor-data.md`가 스트리밍 예시 트리라면, 이 문서는 판단기준 트리다.

- 위치: `data/event-policies/`
- 단위: 설비 유형별 1파일 (27개) + `README.md` (운용 가이드)
- 스키마별 5개로 쪼개지 않는다. 판단은 Canonical `signal_id` 기준 1벌만 정의한다.
- 각 YAML 상단 `transports:`에 프로토콜 1줄만 기록한다 (판단식이 아니라 전달경로).

```
data/event-policies/
  README.md
  cmp_polisher.yaml
  coat_develop_track.yaml
  conveyor_module.yaml
  deposition_cluster.yaml
  die_bonder.yaml
  die_saw.yaml
  etch_chamber.yaml
  final_test_handler.yaml
  hybrid_bonder.yaml
  ion_implanter.yaml
  lithography_scanner.yaml
  metrology_tool.yaml
  mr_muf_molder.yaml
  oht_vehicle.yaml
  robot_cell_proxy.yaml
  thermal_furnace.yaml
  tsv_via_tool.yaml
  utility_air_handler.yaml
  utility_chiller.yaml
  utility_gas_cabinet.yaml
  utility_pump.yaml
  utility_scrubber.yaml
  utility_upw_skid.yaml
  wafer_grinder.yaml
  wafer_loadport_stocker.yaml
  wafer_sorter.yaml
  wet_clean_bench.yaml
```

## PoC 범위 메모

- 설비 카탈로그 기준: 644개 인스턴스, 27개 설비 유형, 24개 공정 구역
- 판단 입력: `docs/telemetry/semiconductor_fab_telemetry_catalog.yaml`의 `signal_id` 그대로 사용
- 전송 매핑: 전공정=Kafka, 후공정=MQTT, 물류=Kafka, 유틸=REST (판단과 무관, 전달경로용)
- 시나리오 주입(`scenario/expected_events`) 없음. 담당자가 이 룰에 맞게 Mock 이벤트를 발생시키면 된다.
- 모든 임계값은 PoC 예시이며 OEM 실장비 규격·실팹 운영값이 아니다.

## 데이터 해석 시 유의사항

- 판단은 정규화 이후 Canonical Telemetry 기준으로만 수행한다.
- 스키마 차이(`NodeId/SVID/flat key/camelKey`)는 파서+매핑표가 흡수한다. 룰에는 `signal_id`만 적는다.
- `schema_type` 5종(opcua/vendor_a/vendor_b/secs/eda)은 파싱 분기용이며 판단식을 바꾸지 않는다.
- 발생시각은 수신시각이 아니라 `source_timestamp_utc` (원본 생성시각) 기준이다.
- Telemetry/State는 Stream 분리, Sequence 독립 관리. State가 운전상태를 결정하고 센서값만으로 RUNNING/STOPPED를 추정하지 않는다.
- `quality: SIMULATED`는 Mock 표시이며 판단 제외 사유가 아니다. `DATA_STALE`만 발화에서 제외한다.

## 판단 원칙 (2-8/2-9/2-10 공통)

- 원본 필드 → 공통 `signal_id` 매핑 후 평가한다.
- Signal 지연은 Publish주기×3 초과 시 `DATA_STALE`로 표시하고 발화에 쓰지 않는다.
- 동일 `message_id`/동일 Sequence는 중복으로 버리고 값을 바꾸지 않는다. `last_seq`보다 작으면 과거데이터로 버린다.
- 재현성: 동일 Seed+시험조건이면 동일 데이터·동일 이벤트가 나와야 한다.
- Relay(케이스1)가 직접 평가하거나, Vantiq(케이스2)이 같은 식을 이식해 평가한다. 식이 바뀌면 이 YAML이 단일 진실공급원(SoT)이다.

## Collection Profile 참조 (2-6)

Motion 10/50/50ms, Process Fast 50/100/100ms, Process Normal 100/250/250ms,
Supervisory 250ms/1s/1s, Facility 1s/5s/5s, Vibration Feature 12.8kHz/1s-window/1s,
Event 즉시. PoC 목표값이며 OEM 보장사양이 아니다.

## 룰 필드 해설

- `policy_id/equipment_type/selector`: 어떤 설비에 적용할지. 유형 기본 + `equipment_ids` 오버라이드 가능.
- `transports.telemetry`: Kafka/MQTT/REST 중 1개. 판단식이 아니라 경로 메모용.
- `inputs`: 쓰는 신호 목록. `collection_profile/freshness_s(=Publish×3)/role` 포함.
- `rules[].rule_id`: `COMPOSITE`(AND 2개) / `SINGLE`(단독 1개) / `EVENT`(불리언·카운트) 3종.
- `when.all`: 밑에 전부 참이면 AND. `any:`를 쓰면 OR (현 27종에는 `all`만 사용).
- `window_s`: 조건들이 이 시간 안에 같이 참이어야 함.
- `require_fresh`: `true`면 STALE 입력이 하나라도 있으면 발화 금지.
- `hysteresis`: 경계 덜컹거림 방지턱. 예: 50에 2.5면 해제는 47.5 밑으로.
- `debounce.consecutive`: 몇 번 연속 참이어야 쏠지. 노이즈 1발 무시용.
- `cooldown_s`: 쏘고 나서 이 시간 안에는 또 안 쏨. 도배 방지.
- `clear/hold_s`: 해제조건 + 유지시간. 만족 유지돼야 플래그 품.
- `actions`: `emit_event` (이벤트 발행) / `set_flag` 아님 `EVENT_TRIP` 등 후속 처리용.

## Relay 사용법 (케이스1)

```python
rules = load_policies("data/event-policies/*.yaml")
# 매 ingest 적용 후: registry.last_good(equipment_id) + window 버퍼로 evaluate(rule)
# 발화 시 event envelope 발행 -> IsaacSim / Vantiq
```

## Vantiq 사용법 (케이스2)

같은 `when/window/cooldown/clear`를 Vantiq 룰로 이식하고 결과 이벤트만 릴레이로 내려준다.
릴레이는 검증+전달만 한다.

## 설비별 정책 파일
