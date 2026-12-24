# vantiq-test2 재재실행 보고서 — 2026-12-24

- 실행 순서: W0 → W6 → W6a → W6b → W7 → W8 (PC5_relay 배치 파일)
- receiver: 사용자 실행 프로세스 유지 (08:38 기동본), sim은 꺼진 상태
- 원본 단계 로그: `reports/t2-logs-20261224-rerun2/` 아래 파일 참조

## 요약 표

| 단계 | 배치 | RunId | 보냄 | 3번 받음 | 5번 받음 | 기대 묶음 | 판정 | 시계 차 |
|---|---|---|---:|---:|---:|---:|---|---:|
| W0 | W0_check_test2.bat | - | - | - | - | - (점검만) | 점검 통과 (EXIT=0) | - |
| W6 | W6_one_each.bat | R2-T2-20261224-135603-789cd1 | 11,538 | 11,538 | 190 | 198 | 실패 | -557.562744140625ms |
| W6a | W6a_one_unit_10s.bat | R2-T2-20261224-135831-a11764 | 1,372 | 1,372 | 10 | 10 | 실패 | -556.47705078125ms |
| W6b | W6b_22_units_1min.bat | R2-T2-20261224-140003-fb15b7 | 107,975 | 107,975 | 1,232 | 1,320 | 실패 | -549.82470703125ms |
| W7 | W7_relation_table.bat | R2-T2-20261224-140224-72f597 | 11,000,774 | 11,000,774 | 127,826 | 133,200 | 실패 | -547.41259765625ms |
| W8 | W8_full.bat | R2-T2-20261224-141353-b5d591 | 1,775,457 | 1,775,457 | 18,623 | 386,400 | 실패 | -551.9228515625ms |

5번 받음의 단위는 표본이 아니라 묶음(보고서) 수다.

## 단계별 결과

### W0 — W0_check_test2.bat

점검만 수행했다 (데이터 송수신 없음). 종료 코드 0.

### W6 — W6_one_each.bat (R2-T2-20261224-135603-789cd1)

- 판정: 실패
- 보냄 11,538 / 실패 0 / 3번 받음 11,538 / 5번 받음 190
- 사유: 1–3 시계 차가 1000 ms를 넘었습니다; P4 불만족; P5 불만족; P6 불만족

| 프로토콜 | 보냄 (3번 Tx) | ACK (sent-failed) | 받은 양 (5번) |
|---|---:|---:|---:|
| Kafka | 128 | 128 | 128 |
| MQTT | 0 | 0 | 0 |
| REST | 62 | 62 | 62 |

핵심 로그 (원본 출력 끝부분):

```
P4 | 불만족 | {"waitMaxMs": 3732, "waitMaxUnit": "ETCH_2_017", "restSendMaxMs": 69, "IngressMax": 4, "IngressLimit": 349.6363636363636, "pendingPeak": 40, "pendingPeakUnit": "ETCH_2_017"}
P5 | 불만족 | {"Bundles": 190, "Expected": 198.0, "Tolerance": 3, "Tx": {"Kafka": {"sent": 128, "failed": 0}, "MQTT": {"sent": 0, "failed": 0}, "REST": {"sent": 62, "failed": 0}, "Events": {"sent": 9, "failed": 0}, "NoRoute": 0}, "OutputEvidence": {}} | E12B 출력 브로커 도착 수 확인 필요
P6 | 불만족 | {"UniqueBundles": 190, "Idle": 9, "ExpectedIdle": null, "ExpectedEnd": null, "JudgedBundles": null, "NextBundles": 181, "LatencyP95Ms": 517.78515625, "MissingTime": 0, "ClockOffsetMs15": -416.78515625, "LatencyDefinition": "ClosedBy=next, (ReceivedAt − PeriodEnd − ClockOffsetMs15) ms; ClockOffsetMs15=받는 쪽−1번; p95=최근접 순위", "JudgedDefinition": "정답과 짝지어 비교한 묶음 수(Matched + Mismatched)", "IdleLimit": 4, "JudgedLimit": 189.0, "EventPass": null}
P7 | 미확인 | {"FinishComplete": true, "FinishSeconds": 0.04865769995376468, "Drained": true, "FinishedUnits": 3, "Units": 3, "ExpectedUnits": 3, "Pending": 0, "Owners": 0, "JoinPending": 0, "JoinOwners": 0, "CpuMaxCores": null} | E11 CPU 합계 확인 필요
sweepMaxMs | 1초 점검 최대(ms) | 11
sweepErrors | 1초 점검 오류(건) | 0
refired | 끝내기 재실행 합계(정보) | 0
수집 뒤 확인 남음: P3(S3)·P7(E11) — 14·S2·S3 수집 뒤 a2d_evidence.json으로 재산출한 판정이 최종
넣기−처리 불일치 (설비·초) 0
R2-T2-20261224-114837-f9c15c · 시험 2 · 보냄 11538 / 실패 0 / 3번 받음 11538 / 5번 받음 190 · 실패 · 1–3 시계 차가 1000 ms를 넘었습니다; P4 불만족; P5 불만족; P6 불만족
실패 — 위 판정 줄을 캡처해서 보내 주세요
����Ϸ��� �ƹ� Ű�� �����ʽÿ� . . . 
```

### W6a — W6a_one_unit_10s.bat (R2-T2-20261224-135831-a11764)

- 판정: 실패
- 보냄 1,372 / 실패 0 / 3번 받음 1,372 / 5번 받음 10
- 묶음 대조: 일치 10 / 다름 0 / 빠짐 0 / 더 나옴 0
- 사유: P4 불만족

| 프로토콜 | 보냄 (3번 Tx) | ACK (sent-failed) | 받은 양 (5번) |
|---|---:|---:|---:|
| Kafka | 10 | 10 | 10 |
| MQTT | 0 | 0 | 0 |
| REST | 0 | 0 | 0 |

핵심 로그 (원본 출력 끝부분):

```
P4 | 만족 | {"waitMaxMs": 225, "waitMaxUnit": "CMP_001", "restSendMaxMs": 0, "IngressMax": 0, "IngressLimit": 274.4, "pendingPeak": 41, "pendingPeakUnit": "CMP_001"}
P5 | 미확인 | {"Bundles": 10, "Expected": 10.0, "Tolerance": 1, "Tx": {"Kafka": {"sent": 10, "failed": 0}, "MQTT": {"sent": 0, "failed": 0}, "REST": {"sent": 0, "failed": 0}, "Events": {"sent": 0, "failed": 0}, "NoRoute": 0}, "OutputEvidence": {}} | E12B 출력 브로커 도착 수 확인 필요
P6 | 미확인 | {"UniqueBundles": 10, "Idle": 1, "ExpectedIdle": null, "ExpectedEnd": null, "JudgedBundles": null, "NextBundles": 9, "LatencyP95Ms": 535.041015625, "MissingTime": 0, "ClockOffsetMs15": -413.041015625, "LatencyDefinition": "ClosedBy=next, (ReceivedAt − PeriodEnd − ClockOffsetMs15) ms; ClockOffsetMs15=받는 쪽−1번; p95=최근접 순위", "JudgedDefinition": "정답과 짝지어 비교한 묶음 수(Matched + Mismatched)", "IdleLimit": 2, "JudgedLimit": 7.0, "EventPass": null}
P7 | 미확인 | {"FinishComplete": true, "FinishSeconds": 0.009161900030449033, "Drained": true, "FinishedUnits": 1, "Units": 1, "ExpectedUnits": 1, "Pending": 0, "Owners": 0, "JoinPending": 0, "JoinOwners": 0, "CpuMaxCores": null} | E11 CPU 합계 확인 필요
sweepMaxMs | 1초 점검 최대(ms) | 1
sweepErrors | 1초 점검 오류(건) | 0
refired | 끝내기 재실행 합계(정보) | 0
수집 뒤 확인 남음: P3(S3)·P5(E12B)·P7(E11) — 14·S2·S3 수집 뒤 a2d_evidence.json으로 재산출한 판정이 최종
넣기−처리 불일치 (설비·초) 0
R2-T2-20261224-115104-a7789c · 시험 2 · 보냄 1372 / 실패 0 / 3번 받음 1372 / 5번 받음 10 · 무효 · 1–3 시계 차가 1000 ms를 넘었습니다; P6 미확인
무효 — 위 메시지를 캡처해서 보내 주세요
����Ϸ��� �ƹ� Ű�� �����ʽÿ� . . . 
```

### W6b — W6b_22_units_1min.bat (R2-T2-20261224-140003-fb15b7)

- 판정: 실패
- 보냄 107,975 / 실패 0 / 3번 받음 107,975 / 5번 받음 1,232
- 사유: 1–3 시계 차가 1000 ms를 넘었습니다; P4 불만족; P5 불만족; P6 불만족

| 프로토콜 | 보냄 (3번 Tx) | ACK (sent-failed) | 받은 양 (5번) |
|---|---:|---:|---:|
| Kafka | 1,008 | 1,008 | 1,008 |
| MQTT | 0 | 0 | 0 |
| REST | 224 | 224 | 224 |

핵심 로그 (원본 출력 끝부분):

```
P4 | 불만족 | {"waitMaxMs": 3795, "waitMaxUnit": "WET_POST_009", "restSendMaxMs": 71, "IngressMax": 2, "IngressLimit": 3599.1666666666665, "pendingPeak": 45, "pendingPeakUnit": "ETCH_1_029"}
P5 | 불만족 | {"Bundles": 1270, "Expected": 1320.0, "Tolerance": 22, "Tx": {"Kafka": {"sent": 1044, "failed": 0}, "MQTT": {"sent": 0, "failed": 0}, "REST": {"sent": 226, "failed": 0}, "Events": {"sent": 50, "failed": 0}, "NoRoute": 0}, "OutputEvidence": {}} | E12B 출력 브로커 도착 수 확인 필요
P6 | 불만족 | {"UniqueBundles": 1270, "Idle": 66, "ExpectedIdle": null, "ExpectedEnd": null, "JudgedBundles": null, "NextBundles": 1204, "LatencyP95Ms": 571.76708984375, "MissingTime": 0, "ClockOffsetMs15": -414.76708984375, "LatencyDefinition": "ClosedBy=next, (ReceivedAt − PeriodEnd − ClockOffsetMs15) ms; ClockOffsetMs15=받는 쪽−1번; p95=최근접 순위", "JudgedDefinition": "정답과 짝지어 비교한 묶음 수(Matched + Mismatched)", "IdleLimit": 23, "JudgedLimit": 1254.0, "EventPass": null}
P7 | 미확인 | {"FinishComplete": true, "FinishSeconds": 0.01660310011357069, "Drained": true, "FinishedUnits": 22, "Units": 22, "ExpectedUnits": 22, "Pending": 0, "Owners": 0, "JoinPending": 0, "JoinOwners": 0, "CpuMaxCores": null} | E11 CPU 합계 확인 필요
sweepMaxMs | 1초 점검 최대(ms) | 59
sweepErrors | 1초 점검 오류(건) | 0
refired | 끝내기 재실행 합계(정보) | 0
수집 뒤 확인 남음: P3(S3)·P7(E11) — 14·S2·S3 수집 뒤 a2d_evidence.json으로 재산출한 판정이 최종
넣기−처리 불일치 (설비·초) 0
R2-T2-20261224-115233-c514d7 · 시험 2 · 보냄 107975 / 실패 0 / 3번 받음 107975 / 5번 받음 1270 · 실패 · 1–3 시계 차가 1000 ms를 넘었습니다; P4 불만족; P5 불만족; P6 불만족
실패 — 위 판정 줄을 캡처해서 보내 주세요
����Ϸ��� �ƹ� Ű�� �����ʽÿ� . . . 
```

### W7 — W7_relation_table.bat (R2-T2-20261224-140224-72f597)

- 판정: 실패
- 보냄 11,000,774 / 실패 0 / 3번 받음 11,000,774 / 5번 받음 127,826
- 사유: 1–3 시계 차가 1000 ms를 넘었습니다; P4 불만족; P5 불만족; P6 불만족

| 프로토콜 | 보냄 (3번 Tx) | ACK (sent-failed) | 받은 양 (5번) |
|---|---:|---:|---:|
| Kafka | 106,202 | 106,202 | 106,202 |
| MQTT | 0 | 0 | 0 |
| REST | 21,624 | 21,624 | 21,624 |

핵심 로그 (원본 출력 끝부분):

```
P5 | 불만족 | {"Bundles": 128691, "Expected": 133200, "Tolerance": 222, "Tx": {"Kafka": {"sent": 106953, "failed": 0}, "MQTT": {"sent": 0, "failed": 0}, "REST": {"sent": 21738, "failed": 0}, "Events": {"sent": 4563, "failed": 0}, "NoRoute": 0}, "OutputEvidence": {}} | E12B 출력 브로커 도착 수 확인 필요
P6 | 불만족 | {"UniqueBundles": 128691, "Idle": 4219, "ExpectedIdle": 1, "ExpectedEnd": 222, "JudgedBundles": 128691, "NextBundles": 124472, "LatencyP95Ms": 1945.9326171875, "MissingTime": 0, "ClockOffsetMs15": -403.9326171875, "LatencyDefinition": "ClosedBy=next, (ReceivedAt − PeriodEnd − ClockOffsetMs15) ms; ClockOffsetMs15=받는 쪽−1번; p95=최근접 순위", "JudgedDefinition": "정답과 짝지어 비교한 묶음 수(Matched + Mismatched)", "IdleLimit": 223, "JudgedLimit": 132534, "EventPass": false}
P7 | 미확인 | {"FinishComplete": true, "FinishSeconds": 0.07264479994773865, "Drained": true, "FinishedUnits": 222, "Units": 222, "ExpectedUnits": 222, "Pending": 0, "Owners": 0, "JoinPending": 0, "JoinOwners": 0, "CpuMaxCores": null} | E11 CPU 합계 확인 필요
sweepMaxMs | 1초 점검 최대(ms) | 4273
sweepErrors | 1초 점검 오류(건) | 0
refired | 끝내기 재실행 합계(정보) | 0
수집 뒤 확인 남음: P3(S3)·P7(E11) — 14·S2·S3 수집 뒤 a2d_evidence.json으로 재산출한 판정이 최종
넣기−처리 불일치 (설비·초) 0
경고: 1초 점검이 1초를 넘음(최대 4,273 ms)
R2-T2-20261224-115453-5e661a · 시험 2 · 보냄 11000774 / 실패 0 / 3번 받음 11000774 / 5번 받음 128691 · 실패 · P4 불만족; P5 불만족; P6 불만족
실패 — 위 판정 줄을 캡처해서 보내 주세요
����Ϸ��� �ƹ� Ű�� �����ʽÿ� . . . 
```

### W8 — W8_full.bat (R2-T2-20261224-141353-b5d591)

- 판정: 실패
- 보냄 1,775,457 / 실패 0 / 3번 받음 1,775,457 / 5번 받음 18,623
- 사유: 1–3 시계 차가 1000 ms를 넘었습니다; M3 3번 대기 5초 초과 2표본 연속 — 실패(천장); P1 불만족; P4 불만족; P5 불만족; P6 불만족

| 프로토콜 | 보냄 (3번 Tx) | ACK (sent-failed) | 받은 양 (5번) |
|---|---:|---:|---:|
| Kafka | 11,713 | 11,713 | 11,713 |
| MQTT | 5,696 | 5,696 | 5,696 |
| REST | 1,214 | 1,214 | 1,214 |

핵심 로그 (원본 출력 끝부분):

```
P6 | 불만족 | {"UniqueBundles": 31594, "Idle": 5476, "ExpectedIdle": null, "ExpectedEnd": null, "JudgedBundles": null, "NextBundles": 25964, "LatencyP95Ms": 60834.514892578125, "MissingTime": 0, "ClockOffsetMs15": -409.514892578125, "LatencyDefinition": "ClosedBy=next, (ReceivedAt − PeriodEnd − ClockOffsetMs15) ms; ClockOffsetMs15=받는 쪽−1번; p95=최근접 순위", "JudgedDefinition": "정답과 짝지어 비교한 묶음 수(Matched + Mismatched)", "IdleLimit": 645, "JudgedLimit": 384468, "EventPass": null}
P7 | 미확인 | {"FinishComplete": true, "FinishSeconds": 12.943688299972564, "Drained": true, "FinishedUnits": 644, "Units": 644, "ExpectedUnits": 644, "Pending": 0, "Owners": 0, "JoinPending": 0, "JoinOwners": 0, "CpuMaxCores": null} | E11 CPU 합계 확인 필요
sweepMaxMs | 1초 점검 최대(ms) | 30163
sweepErrors | 1초 점검 오류(건) | 0
refired | 끝내기 재실행 합계(정보) | 277
대조 못 함: 송신이 Completed가 아닙니다: Stopped
수집 뒤 확인 남음: P3(S3)·P7(E11) — 14·S2·S3 수집 뒤 a2d_evidence.json으로 재산출한 판정이 최종
넣기−처리 불일치 (설비·초) 0
경고: 1초 점검이 1초를 넘음(최대 30,163 ms)
R2-T2-20261224-120701-27f272 · 시험 2 · 보냄 3015617 / 실패 0 / 3번 받음 3013756 / 5번 받음 31594 · 실패 · 1–3 시계 차가 1000 ms를 넘었습니다; M3 3번 대기 5초 초과 2표본 연속 — 실패(천장); P1 불만족; P4 불만족; P5 불만족; P6 불만족
실패 — 위 판정 줄을 캡처해서 보내 주세요
����Ϸ��� �ƹ� Ű�� �����ʽÿ� . . . 
```

## 비고

- sim이 꺼져 있어 스풀 미전송분은 메모리 TTL(60초)로 만료됐다.
  채점은 receiver 파일(run.json/bundles.jsonl/events.jsonl)로 하므로 판정에는 영향이 없다.
- 프로토콜별 전송 대비 수신은 각 단계의 표를 본다.
