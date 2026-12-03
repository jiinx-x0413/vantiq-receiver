# MES PoC Telemetry Mock 데이터

## 페이지 구조

이 문서는 설비 유형별로 Mock Telemetry 전송 예시를 탐색하기 위한 페이지 트리입니다.

- 1단계: 설비 유형 (27개)
- 2단계: 통신 프로토콜 (REST / MQTT / Kafka)
- 3단계: JSON Schema Dialect (5종)
- 각 3단계 페이지: 해당 조합의 전송 메타데이터와 실제 Mock JSON Payload 포함

## PoC 범위 메모

- 현재 설비 카탈로그 기준: 644개 인스턴스, 27개 설비 유형, 24개 공정 구역, 363개 Signal 정의
- PoC 테스트 규모: 500대 / 1,000대 / 5,000대
- 백엔드 비교: Omniverse-only (Legacy BE) 대 Vantiq BE
- 현재 공식 측정 지표: 통신 지연시간
- 이번 버전의 Telemetry 값은 Mock 데이터이며 PhysX로 산출하지 않습니다. PhysX 기반 데이터 산출은 후속 버전 범위입니다.

## 데이터 해석 시 유의사항

- Protocol과 Schema Dialect는 별도 축입니다. Protocol은 전달 수단이고, Dialect는 Payload의 필드명·계층·표현 구조입니다.
- Vendor 명칭, Source Owner, REST 경로, MQTT Topic, Kafka Topic, QoS, CEID/SVID 등은 POC용 Mock 값입니다.
- SECS/GEM, EDA, OPC UA 예시는 JSON Mirror/Relay 표현입니다. 실제 SECS-II, SEMI EDA 또는 OPC UA wire protocol 구현을 의미하지 않습니다.
- 모든 값은 SIMULATED이며 실제 제조사 장비 사양 또는 특정 Fab의 운영 기준값이 아닙니다.

## 설비 페이지


## per-signal 재구성판 안내

- 출력 폴더: `data/MES PoC Telemetry Mock 데이터_per-signal/`
- 분류: 전공정=Kafka, 후공정=MQTT, 물류=Kafka, 유틸=REST
- 각 장비당 해당 프로토콜 1종만 유지 (135개 leaf = Kafka 65 + MQTT 40 + REST 30)
- 각 leaf md 내 payload는 signal당 1 message로 분리, messageId는 signal별 고유값 (실전송시 UUIDv4 동적 부여)

## single-object 변경점 (이번 수정본)
- 출력 폴더: `data/MES PoC Telemetry Mock 데이터_per-signal-object/`
- 길이1 배열 흔적 제거 → 단일 객체로 변경. key는 단수형.
  - opcua_json: `Nodes[1]` → `Node:{...}`
  - eda_trace_json: `dataSources[1]` → `dataSource:{...}`, `samples[1]` → `sample:{...}`
  - secs_gem_mirror_json: `RPT[1]` → `RPT:{...}`, `SV[1]` → `SV:{...}` (약어 key 유지, 값만 객체)
  - vendor_b_nested_json: `sensors{1개}` → `sensor:{sensorId+...}`
  - vendor_a_flat_json: 배열 없음, 변경 없음
- 135개 leaf, 1815개 message 모두 JSON 파싱·messageId 고유성 검증 완료.
