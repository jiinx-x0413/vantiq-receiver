# vantiq-test2 실행 보고서 — 2026-12-23

- 실행 순서: W0 → W6 → W6a → W6b → W7 → W8 (PC5_relay 배치 파일)
- receiver: 사용자 실행 프로세스 유지 (최신 코드), sim은 꺼진 상태
- 원본 단계 로그: `reports/t2-logs-20261223/` 아래 파일 참조

## 요약 표

| 단계 | 배치 | RunId | 보냄 | 3번 받음 | 5번 받음 | 기대 묶음 | 판정 | 시계 차 |
|---|---|---|---:|---:|---:|---:|---|---:|
| W0 | W0_check_test2.bat | - | - | - | - | - (점검만) | 점검 통과 (EXIT=0) | - |
| W6 | W6_one_each.bat | R2-T2-20261223-163030-b084c7 | 11,538 | 11,538 | 198 | 198 | 통과 | -115.7ms |
| W6a | W6a_one_unit_10s.bat | R2-T2-20261223-163255-848006 | 1,372 | 1,372 | 10 | 10 | 통과 | -117.5ms |
| W6b | W6b_22_units_1min.bat | R2-T2-20261223-163427-461f33 | 107,975 | 107,975 | 1,320 | 1,320 | 통과 | -117.0ms |
| W7 | W7_relation_table.bat | R2-T2-20261223-163648-5f8632 | 11,000,774 | 11,000,774 | 46,174 | 133,200 | 실패 | -112.0ms |
| W8 | W8_full.bat | R2-T2-20261223-164852-625fc1 | 1,703,799 | 1,703,799 | 2,262 | 386,400 | 실패 | -110.1ms |

기대 묶음 수는 배치 파일에 적혀 있지 않다. `Start`의 설비 수 × 기간(초)으로
계산하며(채점 코드 P5의 Expected와 같은 식), 허용오차는 설비 수이다.
W0는 점검만 하므로 기대값이 없다.

5번 받음의 단위는 표본이 아니라 묶음(보고서) 수다.

## 단계별 결과

### W0 — W0_check_test2.bat

점검만 수행했다 (데이터 송수신 없음). 종료 코드 0.

### W6 — W6_one_each.bat (R2-T2-20261223-163030-b084c7)

- 판정: 통과
- 보냄 11,538 / 실패 0 / 3번 받음 11,538 / 5번 받음 198
- 묶음 대조: 일치 198 / 다름 0 / 빠짐 0 / 더 나옴 0

핵심 로그 (원본 출력 끝부분):

```
P2 | 만족 | {"overflow": 0, "unreadable": 0, "ingressErrors": 0, "errors": 0, "queueErrors": 0, "joinQueueErrors": 0}
P3 | 미확인 | {"ownerReplaced": 0, "joinReplaced": 0, "S3": {"forcedTermination": null, "CME": null, "errorRateThrottle": 0, "quotaAlarm": null, "containerRestart": null}} | S3 확인 필요
P4 | 만족 | {"waitMaxMs": 972, "waitMaxUnit": "FACILITY_001", "restSendMaxMs": 67, "IngressMax": 1, "IngressLimit": 349.6363636363636, "pendingPeak": 41, "pendingPeakUnit": "ETCH_2_017"}
P5 | 미확인 | {"Bundles": 198, "Expected": 198.0, "Tolerance": 3, "Tx": {"Kafka": {"sent": 132, "failed": 0}, "MQTT": {"sent": 0, "failed": 0}, "REST": {"sent": 66, "failed": 0}, "Events": {"sent": 1, "failed": 0}, "NoRoute": 0}, "OutputEvidence": {}} | E12B 출력 브로커 도착 수 확인 필요
P6 | 만족 | {"UniqueBundles": 198, "Idle": 3, "ExpectedIdle": 0, "ExpectedEnd": 3, "JudgedBundles": 198, "NextBundles": 195, "LatencyP95Ms": 521.7265625, "MissingTime": 0, "ClockOffsetMs15": -115.7265625, "LatencyDefinition": "ClosedBy=next, (ReceivedAt − PeriodEnd − ClockOffsetMs15) ms; ClockOffsetMs15=받는 쪽−1번; p95=최근접 순위", "JudgedDefinition": "정답과 짝지어 비교한 묶음 수(Matched + Mismatched)", "IdleLimit": 3, "JudgedLimit": 189.0, "EventPass": true}
P7 | 미확인 | {"FinishComplete": true, "FinishSeconds": 0.045914300018921494, "Drained": true, "FinishedUnits": 3, "Units": 3, "ExpectedUnits": 3, "Pending": 0, "Owners": 0, "JoinPending": 0, "JoinOwners": 0, "CpuMaxCores": null} | E11 CPU 합계 확인 필요
sweepMaxMs | 1초 점검 최대(ms) | 12
sweepErrors | 1초 점검 오류(건) | 0
refired | 끝내기 재실행 합계(정보) | 0
수집 뒤 확인 남음: P3(S3)·P5(E12B)·P7(E11) — 14·S2·S3 수집 뒤 a2d_evidence.json으로 재산출한 판정이 최종
넣기−처리 불일치 (설비·초) 0
R2-T2-20261223-163030-b084c7 · 시험 2 · 보냄 11538 / 실패 0 / 3번 받음 11538 / 5번 받음 198 · 통과
정상 — 다음: W6a_one_unit_10s.bat
����Ϸ��� �ƹ� Ű�� �����ʽÿ� . . . 
```

### W6a — W6a_one_unit_10s.bat (R2-T2-20261223-163255-848006)

- 판정: 통과
- 보냄 1,372 / 실패 0 / 3번 받음 1,372 / 5번 받음 10
- 묶음 대조: 일치 10 / 다름 0 / 빠짐 0 / 더 나옴 0

핵심 로그 (원본 출력 끝부분):

```
P2 | 만족 | {"overflow": 0, "unreadable": 0, "ingressErrors": 0, "errors": 0, "queueErrors": 0, "joinQueueErrors": 0}
P3 | 미확인 | {"ownerReplaced": 0, "joinReplaced": 0, "S3": {"forcedTermination": null, "CME": null, "errorRateThrottle": 0, "quotaAlarm": null, "containerRestart": null}} | S3 확인 필요
P4 | 만족 | {"waitMaxMs": 216, "waitMaxUnit": "CMP_001", "restSendMaxMs": 0, "IngressMax": 0, "IngressLimit": 274.4, "pendingPeak": 35, "pendingPeakUnit": "CMP_001"}
P5 | 미확인 | {"Bundles": 10, "Expected": 10.0, "Tolerance": 1, "Tx": {"Kafka": {"sent": 10, "failed": 0}, "MQTT": {"sent": 0, "failed": 0}, "REST": {"sent": 0, "failed": 0}, "Events": {"sent": 0, "failed": 0}, "NoRoute": 0}, "OutputEvidence": {}} | E12B 출력 브로커 도착 수 확인 필요
P6 | 만족 | {"UniqueBundles": 10, "Idle": 1, "ExpectedIdle": 0, "ExpectedEnd": 1, "JudgedBundles": 10, "NextBundles": 9, "LatencyP95Ms": 436.501953125, "MissingTime": 0, "ClockOffsetMs15": -117.501953125, "LatencyDefinition": "ClosedBy=next, (ReceivedAt − PeriodEnd − ClockOffsetMs15) ms; ClockOffsetMs15=받는 쪽−1번; p95=최근접 순위", "JudgedDefinition": "정답과 짝지어 비교한 묶음 수(Matched + Mismatched)", "IdleLimit": 1, "JudgedLimit": 7.0, "EventPass": true}
P7 | 미확인 | {"FinishComplete": true, "FinishSeconds": 0.03518830006942153, "Drained": true, "FinishedUnits": 1, "Units": 1, "ExpectedUnits": 1, "Pending": 0, "Owners": 0, "JoinPending": 0, "JoinOwners": 0, "CpuMaxCores": null} | E11 CPU 합계 확인 필요
sweepMaxMs | 1초 점검 최대(ms) | 1
sweepErrors | 1초 점검 오류(건) | 0
refired | 끝내기 재실행 합계(정보) | 0
수집 뒤 확인 남음: P3(S3)·P5(E12B)·P7(E11) — 14·S2·S3 수집 뒤 a2d_evidence.json으로 재산출한 판정이 최종
넣기−처리 불일치 (설비·초) 0
R2-T2-20261223-163255-848006 · 시험 2 · 보냄 1372 / 실패 0 / 3번 받음 1372 / 5번 받음 10 · 통과
정상 — 다음: W6b_22_units_1min.bat
����Ϸ��� �ƹ� Ű�� �����ʽÿ� . . . 
```

### W6b — W6b_22_units_1min.bat (R2-T2-20261223-163427-461f33)

- 판정: 통과
- 보냄 107,975 / 실패 0 / 3번 받음 107,975 / 5번 받음 1,320
- 묶음 대조: 일치 1320 / 다름 0 / 빠짐 0 / 더 나옴 0

핵심 로그 (원본 출력 끝부분):

```
P2 | 만족 | {"overflow": 0, "unreadable": 0, "ingressErrors": 0, "errors": 0, "queueErrors": 0, "joinQueueErrors": 0}
P3 | 미확인 | {"ownerReplaced": 0, "joinReplaced": 0, "S3": {"forcedTermination": null, "CME": null, "errorRateThrottle": 0, "quotaAlarm": null, "containerRestart": null}} | S3 확인 필요
P4 | 만족 | {"waitMaxMs": 858, "waitMaxUnit": "FACILITY_027", "restSendMaxMs": 87, "IngressMax": 101, "IngressLimit": 3599.1666666666665, "pendingPeak": 48, "pendingPeakUnit": "ETCH_1_019"}
P5 | 미확인 | {"Bundles": 1320, "Expected": 1320.0, "Tolerance": 22, "Tx": {"Kafka": {"sent": 1080, "failed": 0}, "MQTT": {"sent": 0, "failed": 0}, "REST": {"sent": 240, "failed": 0}, "Events": {"sent": 0, "failed": 0}, "NoRoute": 0}, "OutputEvidence": {}} | E12B 출력 브로커 도착 수 확인 필요
P6 | 만족 | {"UniqueBundles": 1320, "Idle": 22, "ExpectedIdle": 0, "ExpectedEnd": 22, "JudgedBundles": 1320, "NextBundles": 1298, "LatencyP95Ms": 552.965087890625, "MissingTime": 0, "ClockOffsetMs15": -116.965087890625, "LatencyDefinition": "ClosedBy=next, (ReceivedAt − PeriodEnd − ClockOffsetMs15) ms; ClockOffsetMs15=받는 쪽−1번; p95=최근접 순위", "JudgedDefinition": "정답과 짝지어 비교한 묶음 수(Matched + Mismatched)", "IdleLimit": 22, "JudgedLimit": 1254.0, "EventPass": true}
P7 | 미확인 | {"FinishComplete": true, "FinishSeconds": 0.034685400081798434, "Drained": true, "FinishedUnits": 22, "Units": 22, "ExpectedUnits": 22, "Pending": 0, "Owners": 0, "JoinPending": 0, "JoinOwners": 0, "CpuMaxCores": null} | E11 CPU 합계 확인 필요
sweepMaxMs | 1초 점검 최대(ms) | 57
sweepErrors | 1초 점검 오류(건) | 0
refired | 끝내기 재실행 합계(정보) | 0
수집 뒤 확인 남음: P3(S3)·P5(E12B)·P7(E11) — 14·S2·S3 수집 뒤 a2d_evidence.json으로 재산출한 판정이 최종
넣기−처리 불일치 (설비·초) 0
R2-T2-20261223-163427-461f33 · 시험 2 · 보냄 107975 / 실패 0 / 3번 받음 107975 / 5번 받음 1320 · 통과
정상 — 다음: W7_relation_table.bat
����Ϸ��� �ƹ� Ű�� �����ʽÿ� . . . 
```

### W7 — W7_relation_table.bat (R2-T2-20261223-163648-5f8632)

- 판정: 실패
- 보냄 11,000,774 / 실패 0 / 3번 받음 11,000,774 / 5번 받음 46,174
- 묶음 대조: 일치 45975 / 다름 190 / 빠짐 87016 / 더 나옴 0
- 사유: P4 불만족; P6 불만족
- 전송-수신 실측 대조:
  - 3번 생산 묶음 133,181개 (기대 133,200개, 허용오차 ±222 이내).
    전송 내역은 Kafka 110,381 + REST 22,800 (MQTT 0, 실패 0)이다.
  - 5번 수신(run.json Totals)은 Kafka 23,374 + REST 22,800이다.
    REST는 전량 수신했고, 빠진 87,016개는 전부 Kafka 미소비분이다.
  - 미소비분은 브로커 토픽에 잔존한다 (실측: fab.report.cmp/amhs/cvd
    표본 lag 합계 69,475건). 3번의 생산이 늦어(지연 p95 272,640ms)
    회차 종료 시점에 토픽에 쌓인 양을 receiver가 다 못 읽었다.

핵심 로그 (원본 출력 끝부분):

```
P2 | 만족 | {"overflow": 0, "unreadable": 0, "ingressErrors": 0, "errors": 0, "queueErrors": 0, "joinQueueErrors": 0}
P3 | 미확인 | {"ownerReplaced": 0, "joinReplaced": 0, "S3": {"forcedTermination": null, "CME": null, "errorRateThrottle": 0, "quotaAlarm": null, "containerRestart": null}} | S3 확인 필요
P4 | 불만족 | {"waitMaxMs": 2193, "waitMaxUnit": "FACILITY_030", "restSendMaxMs": 1742, "IngressMax": 0, "IngressLimit": 36669.246666666666, "pendingPeak": 101, "pendingPeakUnit": "FACILITY_019"}
P5 | 미확인 | {"Bundles": 133181, "Expected": 133200, "Tolerance": 222, "Tx": {"Kafka": {"sent": 110381, "failed": 0}, "MQTT": {"sent": 0, "failed": 0}, "REST": {"sent": 22800, "failed": 0}, "Events": {"sent": 73, "failed": 0}, "NoRoute": 0}, "OutputEvidence": {}} | E12B 출력 브로커 도착 수 확인 필요
P6 | 불만족 | {"UniqueBundles": 46165, "Idle": 38, "ExpectedIdle": 1, "ExpectedEnd": 222, "JudgedBundles": 46165, "NextBundles": 46127, "LatencyP95Ms": 272639.9787597656, "MissingTime": 0, "ClockOffsetMs15": -111.978759765625, "LatencyDefinition": "ClosedBy=next, (ReceivedAt − PeriodEnd − ClockOffsetMs15) ms; ClockOffsetMs15=받는 쪽−1번; p95=최근접 순위", "JudgedDefinition": "정답과 짝지어 비교한 묶음 수(Matched + Mismatched)", "IdleLimit": 223, "JudgedLimit": 132534, "EventPass": false}
P7 | 미확인 | {"FinishComplete": true, "FinishSeconds": 2.1112875000108033, "Drained": true, "FinishedUnits": 222, "Units": 222, "ExpectedUnits": 222, "Pending": 0, "Owners": 0, "JoinPending": 0, "JoinOwners": 0, "CpuMaxCores": null} | E11 CPU 합계 확인 필요
sweepMaxMs | 1초 점검 최대(ms) | 931
sweepErrors | 1초 점검 오류(건) | 0
refired | 끝내기 재실행 합계(정보) | 1
수집 뒤 확인 남음: P3(S3)·P5(E12B)·P7(E11) — 14·S2·S3 수집 뒤 a2d_evidence.json으로 재산출한 판정이 최종
넣기−처리 불일치 (설비·초) 0
R2-T2-20261223-163648-5f8632 · 시험 2 · 보냄 11000774 / 실패 0 / 3번 받음 11000774 / 5번 받음 46174 · 실패 · P4 불만족; P6 불만족
실패 — 위 판정 줄을 캡처해서 보내 주세요
����Ϸ��� �ƹ� Ű�� �����ʽÿ� . . . 
```

### W8 — W8_full.bat (R2-T2-20261223-164852-625fc1)

- 판정: 실패
- 보냄 1,703,799 / 실패 0 / 3번 받음 1,703,799 / 5번 받음 2,262
- 사유: M3 3번 대기 5초 초과 2표본 연속 — 실패(천장); P1 불만족; P4 불만족; P5 불만족; P6 불만족
- 전송-수신 실측 대조:
  - 3번 생산 묶음은 18,396개뿐이다 (기대 386,400개의 4.8%).
    전송 내역은 Kafka 11,273 + MQTT 5,870 + REST 1,253 (실패 0)이다.
  - 5번 수신(run.json Totals)은 Kafka 496 + MQTT 513 + REST 1,253이다.
    REST는 전량 수신했고, Kafka/MQTT의 나머지는 토픽/세션에 남았다.
  - P4 실측: 최대 대기 22,729ms (IMPLANT_013), 입력 백로그 최대
    668,651건 (한도 104,974건 초과), 1초 점검 최대 18,154ms.
    3번 입력 천장에 걸려 생산이 조기 중단된 것이 본체이다.

핵심 로그 (원본 출력 끝부분):

```
P4 | 불만족 | {"waitMaxMs": 22729, "waitMaxUnit": "IMPLANT_013", "restSendMaxMs": 1796, "IngressMax": 668651, "IngressLimit": 104974.31, "pendingPeak": 1729, "pendingPeakUnit": "REWORK_014"}
P5 | 불만족 | {"Bundles": 18396, "Expected": 386400, "Tolerance": 644, "Tx": {"Kafka": {"sent": 11273, "failed": 0}, "MQTT": {"sent": 5870, "failed": 0}, "REST": {"sent": 1253, "failed": 0}, "Events": {"sent": 3158, "failed": 0}, "NoRoute": 0}, "OutputEvidence": {}} | E12B 출력 브로커 도착 수 확인 필요
P6 | 불만족 | {"UniqueBundles": 2256, "Idle": 167, "ExpectedIdle": null, "ExpectedEnd": null, "JudgedBundles": null, "NextBundles": 2084, "LatencyP95Ms": 79475.052734375, "MissingTime": 0, "ClockOffsetMs15": -110.052734375, "LatencyDefinition": "ClosedBy=next, (ReceivedAt − PeriodEnd − ClockOffsetMs15) ms; ClockOffsetMs15=받는 쪽−1번; p95=최근접 순위", "JudgedDefinition": "정답과 짝지어 비교한 묶음 수(Matched + Mismatched)", "IdleLimit": 645, "JudgedLimit": 384468, "EventPass": null}
P7 | 미확인 | {"FinishComplete": true, "FinishSeconds": 8.63811679999344, "Drained": true, "FinishedUnits": 644, "Units": 644, "ExpectedUnits": 644, "Pending": 0, "Owners": 0, "JoinPending": 0, "JoinOwners": 0, "CpuMaxCores": null} | E11 CPU 합계 확인 필요
sweepMaxMs | 1초 점검 최대(ms) | 18154
sweepErrors | 1초 점검 오류(건) | 0
refired | 끝내기 재실행 합계(정보) | 151
대조 못 함: 송신이 Completed가 아닙니다: Stopped
수집 뒤 확인 남음: P3(S3)·P7(E11) — 14·S2·S3 수집 뒤 a2d_evidence.json으로 재산출한 판정이 최종
넣기−처리 불일치 (설비·초) 0
경고: 1초 점검이 1초를 넘음(최대 18,154 ms)
R2-T2-20261223-164852-625fc1 · 시험 2 · 보냄 1703799 / 실패 0 / 3번 받음 1703799 / 5번 받음 2262 · 실패 · M3 3번 대기 5초 초과 2표본 연속 — 실패(천장); P1 불만족; P4 불만족; P5 불만족; P6 불만족
실패 — 위 판정 줄을 캡처해서 보내 주세요
����Ϸ��� �ƹ� Ű�� �����ʽÿ� . . . 
```

## 비고

- sim이 꺼져 있어 스풀 미전송분은 메모리 TTL(60초)로 만료됐다.
  채점은 receiver 파일(run.json/bundles.jsonl/events.jsonl)로 하므로 판정에는 영향이 없다.
- W7의 부족분(87,016개)은 전부 Kafka 미소비분이다. 3번은 133,181개를
  만들었고 REST는 전량 전달됐으며, Kafka는 생산 지연과 종료 시점
  lane 중단이 겹쳐 토픽에 남았다. W8의 부족분은 3번 생산이
  18,396개에서 멈춘 것(M3 천장)이 본체다.
