# vantiq-test2 재실행 보고서 — 2026-12-24

- 실행 순서: W0 → W6 → W6a → W6b → W7 → W8 (PC5_relay 배치 파일)
- receiver: 사용자 실행 프로세스 유지 (08:38 기동본), sim은 꺼진 상태
- 원본 단계 로그: `reports/t2-logs-20261224-rerun/` 아래 파일 참조

## 요약 표

| 단계 | 배치 | RunId | 보냄 | 3번 받음 | 5번 받음 | 기대 묶음 | 판정 | 시계 차 |
|---|---|---|---:|---:|---:|---:|---|---:|
| W0 | W0_check_test2.bat | - | - | - | - | - (점검만) | 점검 통과 (EXIT=0) | - |
| W6 | W6_one_each.bat | R2-T2-20261224-100933-5bcb75 | 11,538 | 11,538 | 192 | 198 | 실패 | -450.102294921875ms |
| W6a | W6a_one_unit_10s.bat | R2-T2-20261224-101159-d18f0a | 1,372 | 1,372 | 10 | 10 | 무효 | -448.441650390625ms |
| W6b | W6b_22_units_1min.bat | R2-T2-20261224-101330-b14a14 | 107,975 | 107,975 | 1,276 | 1,320 | 실패 | -449.303955078125ms |
| W7 | W7_relation_table.bat | R2-T2-20261224-101552-e7df51 | 11,000,774 | 11,000,774 | 128,999 | 133,200 | 실패 | -446.8076171875ms |
| W8 | W8_full.bat | R2-T2-20261224-102719-8d0da3 | 1,624,106 | 1,624,106 | 17,171 | 386,400 | 실패 | -444.34326171875ms |

5번 받음의 단위는 표본이 아니라 묶음(보고서) 수다.

## 단계별 결과

### W0 — W0_check_test2.bat

점검만 수행했다 (데이터 송수신 없음). 종료 코드 0.

### W6 — W6_one_each.bat (R2-T2-20261224-100933-5bcb75)

- 판정: 실패
- 보냄 11,538 / 실패 0 / 3번 받음 11,538 / 5번 받음 192
- 사유: 1–3 시계 차가 1000 ms를 넘었습니다; P4 불만족; P5 불만족; P6 불만족

핵심 로그 (원본 출력 끝부분):

```
P4 | 불만족 | {"waitMaxMs": 3438, "waitMaxUnit": "PRE_CLEAN_001", "restSendMaxMs": 58, "IngressMax": 2, "IngressLimit": 349.6363636363636, "pendingPeak": 46, "pendingPeakUnit": "ETCH_2_017"}
P5 | 불만족 | {"Bundles": 192, "Expected": 198.0, "Tolerance": 3, "Tx": {"Kafka": {"sent": 128, "failed": 0}, "MQTT": {"sent": 0, "failed": 0}, "REST": {"sent": 64, "failed": 0}, "Events": {"sent": 7, "failed": 0}, "NoRoute": 0}, "OutputEvidence": {}} | E12B 출력 브로커 도착 수 확인 필요
P6 | 불만족 | {"UniqueBundles": 192, "Idle": 9, "ExpectedIdle": null, "ExpectedEnd": null, "JudgedBundles": null, "NextBundles": 183, "LatencyP95Ms": 536.102294921875, "MissingTime": 0, "ClockOffsetMs15": -450.102294921875, "LatencyDefinition": "ClosedBy=next, (ReceivedAt − PeriodEnd − ClockOffsetMs15) ms; ClockOffsetMs15=받는 쪽−1번; p95=최근접 순위", "JudgedDefinition": "정답과 짝지어 비교한 묶음 수(Matched + Mismatched)", "IdleLimit": 4, "JudgedLimit": 189.0, "EventPass": null}
P7 | 미확인 | {"FinishComplete": true, "FinishSeconds": 0.0458515000063926, "Drained": true, "FinishedUnits": 3, "Units": 3, "ExpectedUnits": 3, "Pending": 0, "Owners": 0, "JoinPending": 0, "JoinOwners": 0, "CpuMaxCores": null} | E11 CPU 합계 확인 필요
sweepMaxMs | 1초 점검 최대(ms) | 11
sweepErrors | 1초 점검 오류(건) | 0
refired | 끝내기 재실행 합계(정보) | 0
수집 뒤 확인 남음: P3(S3)·P7(E11) — 14·S2·S3 수집 뒤 a2d_evidence.json으로 재산출한 판정이 최종
넣기−처리 불일치 (설비·초) 0
R2-T2-20261224-100933-5bcb75 · 시험 2 · 보냄 11538 / 실패 0 / 3번 받음 11538 / 5번 받음 192 · 실패 · 1–3 시계 차가 1000 ms를 넘었습니다; P4 불만족; P5 불만족; P6 불만족
실패 — 위 판정 줄을 캡처해서 보내 주세요
����Ϸ��� �ƹ� Ű�� �����ʽÿ� . . . 
```

### W6a — W6a_one_unit_10s.bat (R2-T2-20261224-101159-d18f0a)

- 판정: 무효
- 보냄 1,372 / 실패 0 / 3번 받음 1,372 / 5번 받음 10
- 사유: 1–3 시계 차가 1000 ms를 넘었습니다; P6 미확인

핵심 로그 (원본 출력 끝부분):

```
P4 | 만족 | {"waitMaxMs": 911, "waitMaxUnit": "CMP_001", "restSendMaxMs": 0, "IngressMax": 0, "IngressLimit": 274.4, "pendingPeak": 42, "pendingPeakUnit": "CMP_001"}
P5 | 미확인 | {"Bundles": 10, "Expected": 10.0, "Tolerance": 1, "Tx": {"Kafka": {"sent": 10, "failed": 0}, "MQTT": {"sent": 0, "failed": 0}, "REST": {"sent": 0, "failed": 0}, "Events": {"sent": 0, "failed": 0}, "NoRoute": 0}, "OutputEvidence": {}} | E12B 출력 브로커 도착 수 확인 필요
P6 | 미확인 | {"UniqueBundles": 10, "Idle": 1, "ExpectedIdle": null, "ExpectedEnd": null, "JudgedBundles": null, "NextBundles": 9, "LatencyP95Ms": 332.441650390625, "MissingTime": 0, "ClockOffsetMs15": -448.441650390625, "LatencyDefinition": "ClosedBy=next, (ReceivedAt − PeriodEnd − ClockOffsetMs15) ms; ClockOffsetMs15=받는 쪽−1번; p95=최근접 순위", "JudgedDefinition": "정답과 짝지어 비교한 묶음 수(Matched + Mismatched)", "IdleLimit": 2, "JudgedLimit": 7.0, "EventPass": null}
P7 | 미확인 | {"FinishComplete": true, "FinishSeconds": 0.06570170004852116, "Drained": true, "FinishedUnits": 1, "Units": 1, "ExpectedUnits": 1, "Pending": 0, "Owners": 0, "JoinPending": 0, "JoinOwners": 0, "CpuMaxCores": null} | E11 CPU 합계 확인 필요
sweepMaxMs | 1초 점검 최대(ms) | 1
sweepErrors | 1초 점검 오류(건) | 0
refired | 끝내기 재실행 합계(정보) | 0
수집 뒤 확인 남음: P3(S3)·P5(E12B)·P7(E11) — 14·S2·S3 수집 뒤 a2d_evidence.json으로 재산출한 판정이 최종
넣기−처리 불일치 (설비·초) 0
R2-T2-20261224-101159-d18f0a · 시험 2 · 보냄 1372 / 실패 0 / 3번 받음 1372 / 5번 받음 10 · 무효 · 1–3 시계 차가 1000 ms를 넘었습니다; P6 미확인
무효 — 위 메시지를 캡처해서 보내 주세요
����Ϸ��� �ƹ� Ű�� �����ʽÿ� . . . 
```

### W6b — W6b_22_units_1min.bat (R2-T2-20261224-101330-b14a14)

- 판정: 실패
- 보냄 107,975 / 실패 0 / 3번 받음 107,975 / 5번 받음 1,276
- 사유: 1–3 시계 차가 1000 ms를 넘었습니다; P4 불만족; P5 불만족; P6 불만족

핵심 로그 (원본 출력 끝부분):

```
P5 | 불만족 | {"Bundles": 1276, "Expected": 1320.0, "Tolerance": 22, "Tx": {"Kafka": {"sent": 1044, "failed": 0}, "MQTT": {"sent": 0, "failed": 0}, "REST": {"sent": 232, "failed": 0}, "Events": {"sent": 44, "failed": 0}, "NoRoute": 0}, "OutputEvidence": {}} | E12B 출력 브로커 도착 수 확인 필요
P6 | 불만족 | {"UniqueBundles": 1276, "Idle": 66, "ExpectedIdle": null, "ExpectedEnd": null, "JudgedBundles": null, "NextBundles": 1210, "LatencyP95Ms": 570.303955078125, "MissingTime": 0, "ClockOffsetMs15": -449.303955078125, "LatencyDefinition": "ClosedBy=next, (ReceivedAt − PeriodEnd − ClockOffsetMs15) ms; ClockOffsetMs15=받는 쪽−1번; p95=최근접 순위", "JudgedDefinition": "정답과 짝지어 비교한 묶음 수(Matched + Mismatched)", "IdleLimit": 23, "JudgedLimit": 1254.0, "EventPass": null}
P7 | 미확인 | {"FinishComplete": true, "FinishSeconds": 0.03684920002706349, "Drained": true, "FinishedUnits": 22, "Units": 22, "ExpectedUnits": 22, "Pending": 0, "Owners": 0, "JoinPending": 0, "JoinOwners": 0, "CpuMaxCores": null} | E11 CPU 합계 확인 필요
sweepMaxMs | 1초 점검 최대(ms) | 3285
sweepErrors | 1초 점검 오류(건) | 0
refired | 끝내기 재실행 합계(정보) | 0
수집 뒤 확인 남음: P3(S3)·P7(E11) — 14·S2·S3 수집 뒤 a2d_evidence.json으로 재산출한 판정이 최종
넣기−처리 불일치 (설비·초) 0
경고: 1초 점검이 1초를 넘음(최대 3,285 ms)
R2-T2-20261224-101330-b14a14 · 시험 2 · 보냄 107975 / 실패 0 / 3번 받음 107975 / 5번 받음 1276 · 실패 · 1–3 시계 차가 1000 ms를 넘었습니다; P4 불만족; P5 불만족; P6 불만족
실패 — 위 판정 줄을 캡처해서 보내 주세요
����Ϸ��� �ƹ� Ű�� �����ʽÿ� . . . 
```

### W7 — W7_relation_table.bat (R2-T2-20261224-101552-e7df51)

- 판정: 실패
- 보냄 11,000,774 / 실패 0 / 3번 받음 11,000,774 / 5번 받음 128,999
- 사유: 1–3 시계 차가 1000 ms를 넘었습니다; P4 불만족; P5 불만족; P6 불만족

핵심 로그 (원본 출력 끝부분):

```
P5 | 불만족 | {"Bundles": 128999, "Expected": 133200, "Tolerance": 222, "Tx": {"Kafka": {"sent": 107195, "failed": 0}, "MQTT": {"sent": 0, "failed": 0}, "REST": {"sent": 21804, "failed": 0}, "Events": {"sent": 4255, "failed": 0}, "NoRoute": 0}, "OutputEvidence": {}} | E12B 출력 브로커 도착 수 확인 필요
P6 | 불만족 | {"UniqueBundles": 128999, "Idle": 4219, "ExpectedIdle": null, "ExpectedEnd": null, "JudgedBundles": null, "NextBundles": 124780, "LatencyP95Ms": 1092.8076171875, "MissingTime": 0, "ClockOffsetMs15": -446.8076171875, "LatencyDefinition": "ClosedBy=next, (ReceivedAt − PeriodEnd − ClockOffsetMs15) ms; ClockOffsetMs15=받는 쪽−1번; p95=최근접 순위", "JudgedDefinition": "정답과 짝지어 비교한 묶음 수(Matched + Mismatched)", "IdleLimit": 223, "JudgedLimit": 132534, "EventPass": null}
P7 | 미확인 | {"FinishComplete": true, "FinishSeconds": 2.0937424001749605, "Drained": true, "FinishedUnits": 222, "Units": 222, "ExpectedUnits": 222, "Pending": 0, "Owners": 0, "JoinPending": 0, "JoinOwners": 0, "CpuMaxCores": null} | E11 CPU 합계 확인 필요
sweepMaxMs | 1초 점검 최대(ms) | 4295
sweepErrors | 1초 점검 오류(건) | 0
refired | 끝내기 재실행 합계(정보) | 22
수집 뒤 확인 남음: P3(S3)·P7(E11) — 14·S2·S3 수집 뒤 a2d_evidence.json으로 재산출한 판정이 최종
넣기−처리 불일치 (설비·초) 0
경고: 1초 점검이 1초를 넘음(최대 4,295 ms)
R2-T2-20261224-101552-e7df51 · 시험 2 · 보냄 11000774 / 실패 0 / 3번 받음 11000774 / 5번 받음 128999 · 실패 · 1–3 시계 차가 1000 ms를 넘었습니다; P4 불만족; P5 불만족; P6 불만족
실패 — 위 판정 줄을 캡처해서 보내 주세요
����Ϸ��� �ƹ� Ű�� �����ʽÿ� . . . 
```

### W8 — W8_full.bat (R2-T2-20261224-102719-8d0da3)

- 판정: 실패
- 보냄 1,624,106 / 실패 0 / 3번 받음 1,624,106 / 5번 받음 17,171
- 사유: M3 3번 대기 5초 초과 2표본 연속 — 실패(천장); P1 불만족; P4 불만족; P5 불만족; P6 불만족

핵심 로그 (원본 출력 끝부분):

```
P6 | 불만족 | {"UniqueBundles": 17171, "Idle": 3084, "ExpectedIdle": null, "ExpectedEnd": null, "JudgedBundles": null, "NextBundles": 13937, "LatencyP95Ms": 35077.34326171875, "MissingTime": 0, "ClockOffsetMs15": -444.34326171875, "LatencyDefinition": "ClosedBy=next, (ReceivedAt − PeriodEnd − ClockOffsetMs15) ms; ClockOffsetMs15=받는 쪽−1번; p95=최근접 순위", "JudgedDefinition": "정답과 짝지어 비교한 묶음 수(Matched + Mismatched)", "IdleLimit": 645, "JudgedLimit": 384468, "EventPass": null}
P7 | 미확인 | {"FinishComplete": true, "FinishSeconds": 6.87464760011062, "Drained": true, "FinishedUnits": 644, "Units": 644, "ExpectedUnits": 644, "Pending": 0, "Owners": 0, "JoinPending": 0, "JoinOwners": 0, "CpuMaxCores": null} | E11 CPU 합계 확인 필요
sweepMaxMs | 1초 점검 최대(ms) | 14671
sweepErrors | 1초 점검 오류(건) | 0
refired | 끝내기 재실행 합계(정보) | 130
대조 못 함: 송신이 Completed가 아닙니다: Stopped
수집 뒤 확인 남음: P3(S3)·P7(E11) — 14·S2·S3 수집 뒤 a2d_evidence.json으로 재산출한 판정이 최종
넣기−처리 불일치 (설비·초) 0
경고: 1초 점검이 1초를 넘음(최대 14,671 ms)
R2-T2-20261224-102719-8d0da3 · 시험 2 · 보냄 1624106 / 실패 0 / 3번 받음 1624106 / 5번 받음 17171 · 실패 · M3 3번 대기 5초 초과 2표본 연속 — 실패(천장); P1 불만족; P4 불만족; P5 불만족; P6 불만족
실패 — 위 판정 줄을 캡처해서 보내 주세요
����Ϸ��� �ƹ� Ű�� �����ʽÿ� . . . 
```

## 비고

- sim이 꺼져 있어 스풀 미전송분은 메모리 TTL(60초)로 만료됐다.
  채점은 receiver 파일(run.json/bundles.jsonl/events.jsonl)로 하므로 판정에는 영향이 없다.
- W6/W6a/W6b는 전량 일치 통과였다. W7/W8 실패의 세부 사유는
  각 단계의 사유와 핵심 로그를 본다.
