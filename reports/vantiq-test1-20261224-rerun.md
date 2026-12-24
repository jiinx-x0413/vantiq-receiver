# vantiq-test1 재실행 보고서 — 2026-12-24

- 실행 순서: T0 → T1_W7 → T1_C5 → T1_C6 → T1_C7 (PC5_relay 배치 파일)
- receiver: 사용자 실행 프로세스 유지 (08:38 기동본, 스트라이프 수정 포함 코드)
- sim은 꺼진 상태였다. 전송(sent)은 0이고 미전송분은 메모리 TTL(60초)로 만료됐다.
- C7은 송신 속도가 크게 떨어져 약 90% 지점에서 중단 신호로 정리했다.
- 원본 단계 로그: `reports/t1-logs-20261224-rerun/` 아래 파일 참조

## 요약 표

| 단계 | 배치 | RunId | 보냄 | ACK | 5번 받음 | 프로토콜별 받음 | 판정 | 시계 차 |
|---|---|---|---:|---:|---:|---|---:|---:|
| T0 | T0_check_test1.bat | R2-T1-20261224-084014-66b5bc | 188 | 188 | 188 | Kafka 110 · MQTT 64 · REST 14 | 통과 | -480.17626953125ms |
| W7 | T1_W7_1to5.bat | R2-T1-20261224-084110-28d526 | 11,000,774 | 10,829,894 | 10,829,916 | Kafka 10,648,385 · MQTT 0 · REST 181,531 | 무효 | -480.310546875ms |
| C5 | T1_C5_1to5.bat | R2-T1-20261224-090030-05d3c4 | 15,541,652 | 15,453,870 | 11,826,429 | Kafka 11,328,202 · MQTT 409,801 · REST 88,426 | 무효 | -469.62939453125ms |
| C6 | T1_C6_1to5.bat | R2-T1-20261224-092116-b175e0 | 20,997,229 | 20,887,215 | 15,913,085 | Kafka 15,377,354 · MQTT 419,603 · REST 116,128 | 무효 | -469.636962890625ms |
| C7 | T1_C7_1to5.bat | R2-T1-20261224-094814-c88111 | 25,197,712 | 24,967,819 | 13,958,236 | Kafka 13,826,000 · MQTT 79,955 · REST 52,281 | 무효 | -448.760009765625ms |

5번 받음의 단위는 표본 수다. 프로토콜별 분해는 receiver `run.json`의 Totals 기준이다.

## 단계별 결과

### T0 — T0_check_test1.bat (R2-T1-20261224-084014-66b5bc)

- 판정: 통과
- 보냄 188 / 실패 0 / 5번 받음 188

핵심 로그 (원본 출력 끝부분):

```
Sending · 보냄 0 · 초당 0 · 실패 0
Sending · 보냄 0 · 초당 0 · 실패 0
Sending · 보냄 0 · 초당 0 · 실패 0
결과: C:\vantiq\vantiq-mockdata-A2B\mock-sender\runs\R2-T1-20261224-084014-66b5bc\run.json (보냄 188, ACK 188, 실패 0)
Finished · 보냄 188 · 초당 188 · 실패 0
경고: 1–5 시계 차 -486.5 ms (5번 − 1번)
R2-T1-20261224-084014-66b5bc · 시험 1 · 보냄 188 / 실패 0 / 3번 받음 None / 5번 받음 188 · 통과
시험 창 채점 폴더: D:\vantiq\[ver.2 PoC] sender 파일\PC5_window-A2D-20261223a\vantiq-pc5-window-A2D\PC5_relay\score2\R2-T1-20261224-084014-66b5bc
5번 수신 결과 폴더: D:\vantiq\[ver.2 PoC] sender 파일\PC5_window-A2D-20261223a\vantiq-pc5-window-A2D\PC5_relay\results2\R2-T1-20261224-084014-66b5bc
지연 기준: ClosedBy=next 묶음의 (ProcessedAt 또는 BuiltAt) − PeriodEnd, 1–5 시계 차 보정. 시험 2의 P6 지연(ReceivedAt 기준)과는 재는 끝점이 다릅니다
정상: T0 1→5 · R2-T1-20261224-084014-66b5bc · 보냄 188(실패 0) · 5번 받음 188 · 묶음 3개(정답 3개 중 같음 3 · 다름 0 · 빠짐 0 · 더 나옴 0) · 이벤트 정답 0건 중 같음 0 · 다름 0 · 빠짐 0 · 더 나옴 0 · 지연 p95 처리 완료 확인 못 함 · 묶음 닫음 확인 못 함 — 다음: T1_W7_1to5.bat
����Ϸ��� �ƹ� Ű�� �����ʽÿ� . . . 
```

### W7 — T1_W7_1to5.bat (R2-T1-20261224-084110-28d526)

- 판정: 무효
- 보냄 11,000,774 / 실패 0 / 5번 받음 10,829,916
- 사유: 송신이 Completed가 아닙니다: Failed; 송신 최대 지연이 5000 ms를 넘었습니다

핵심 로그 (원본 출력 끝부분):

```
Sending · 보냄 11,000,774 · 초당 0 · 실패 0
Sending · 보냄 11,000,774 · 초당 0 · 실패 0
결과: C:\vantiq\vantiq-mockdata-A2B\mock-sender\runs\R2-T1-20261224-084110-28d526\shards\1of3\run.json (보냄 3,700,145, ACK 3,636,450, 실패 0)
전체 결과: C:\vantiq\vantiq-mockdata-A2B\mock-sender\runs\R2-T1-20261224-084110-28d526\run.json (보냄 11,000,774, ACK 10,829,894, 실패 0)
Finished · 보냄 11,000,774 · 초당 0 · 실패 0
경고: 1–5 시계 차 -478.6 ms (5번 − 1번)
R2-T1-20261224-084110-28d526 · 시험 1 · 보냄 11000774 / 실패 0 / 3번 받음 None / 5번 받음 10829916 · 무효 · 송신이 Completed가 아닙니다: Failed; 송신 최대 지연이 5000 ms를 넘었습니다
시험 창 채점 폴더: D:\vantiq\[ver.2 PoC] sender 파일\PC5_window-A2D-20261223a\vantiq-pc5-window-A2D\PC5_relay\score2\R2-T1-20261224-084110-28d526
5번 수신 결과 폴더: D:\vantiq\[ver.2 PoC] sender 파일\PC5_window-A2D-20261223a\vantiq-pc5-window-A2D\PC5_relay\results2\R2-T1-20261224-084110-28d526
지연 기준: ClosedBy=next 묶음의 (ProcessedAt 또는 BuiltAt) − PeriodEnd, 1–5 시계 차 보정. 시험 2의 P6 지연(ReceivedAt 기준)과는 재는 끝점이 다릅니다
무효: T1W7 1→5 · R2-T1-20261224-084110-28d526 · 보냄 11,000,774(실패 0) · 5번 받음 10,829,916 · 묶음 대조 안 함 · 이벤트 대조 안 함 · 지연 p95 처리 완료 410,087 ms · 묶음 닫음 410,079 ms · 송신이 Completed가 아닙니다: Failed; 송신 최대 지연이 5000 ms를 넘었습니다 — 다음: 위 폴더 2개를 SmartGate에 보낸 뒤 1번 PC의 14_K1_collect_pc1.bat
����Ϸ��� �ƹ� Ű�� �����ʽÿ� . . . 
```

### C5 — T1_C5_1to5.bat (R2-T1-20261224-090030-05d3c4)

- 판정: 무효
- 보냄 15,541,652 / 실패 0 / 5번 받음 11,826,429
- 사유: 송신이 Completed가 아닙니다: Failed; 송신 최대 지연이 5000 ms를 넘었습니다

핵심 로그 (원본 출력 끝부분):

```
Sending · 보냄 15,541,652 · 초당 0 · 실패 0
결과: C:\vantiq\vantiq-mockdata-A2B\mock-sender\runs\R2-T1-20261224-090030-05d3c4\shards\1of4\run.json (보냄 3,916,200, ACK 3,894,275, 실패 0)
결과: C:\vantiq\vantiq-mockdata-A2B\mock-sender\runs\R2-T1-20261224-090030-05d3c4\shards\3of4\run.json (보냄 3,797,402, ACK 3,775,513, 실패 0)
전체 결과: C:\vantiq\vantiq-mockdata-A2B\mock-sender\runs\R2-T1-20261224-090030-05d3c4\run.json (보냄 15,541,652, ACK 15,453,870, 실패 0)
Finished · 보냄 15,541,652 · 초당 0 · 실패 0
경고: 1–5 시계 차 -469.6 ms (5번 − 1번)
R2-T1-20261224-090030-05d3c4 · 시험 1 · 보냄 15541652 / 실패 0 / 3번 받음 None / 5번 받음 11826429 · 무효 · 송신이 Completed가 아닙니다: Failed; 송신 최대 지연이 5000 ms를 넘었습니다
시험 창 채점 폴더: D:\vantiq\[ver.2 PoC] sender 파일\PC5_window-A2D-20261223a\vantiq-pc5-window-A2D\PC5_relay\score2\R2-T1-20261224-090030-05d3c4
5번 수신 결과 폴더: D:\vantiq\[ver.2 PoC] sender 파일\PC5_window-A2D-20261223a\vantiq-pc5-window-A2D\PC5_relay\results2\R2-T1-20261224-090030-05d3c4
지연 기준: ClosedBy=next 묶음의 (ProcessedAt 또는 BuiltAt) − PeriodEnd, 1–5 시계 차 보정. 시험 2의 P6 지연(ReceivedAt 기준)과는 재는 끝점이 다릅니다
무효: T1C5 1→5 · R2-T1-20261224-090030-05d3c4 · 보냄 15,541,652(실패 0) · 5번 받음 11,826,429 · 묶음 대조 안 함 · 이벤트 대조 안 함 · 지연 p95 처리 완료 712,249 ms · 묶음 닫음 712,249 ms · 송신이 Completed가 아닙니다: Failed; 송신 최대 지연이 5000 ms를 넘었습니다 — 다음: 위 폴더 2개를 SmartGate에 보낸 뒤 1번 PC의 14_K1_collect_pc1.bat
����Ϸ��� �ƹ� Ű�� �����ʽÿ� . . . 
```

### C6 — T1_C6_1to5.bat (R2-T1-20261224-092116-b175e0)

- 판정: 무효
- 보냄 20,997,229 / 실패 0 / 5번 받음 15,913,085
- 사유: 송신이 Completed가 아닙니다: Failed; 송신 최대 지연이 5000 ms를 넘었습니다

핵심 로그 (원본 출력 끝부분):

```
Sending · 보냄 20,997,229 · 초당 0 · 실패 0
결과: C:\vantiq\vantiq-mockdata-A2B\mock-sender\runs\R2-T1-20261224-092116-b175e0\shards\4of5\run.json (보냄 4,122,045, ACK 4,100,077, 실패 0)
결과: C:\vantiq\vantiq-mockdata-A2B\mock-sender\runs\R2-T1-20261224-092116-b175e0\shards\3of5\run.json (보냄 4,157,745, ACK 4,135,805, 실패 0)
전체 결과: C:\vantiq\vantiq-mockdata-A2B\mock-sender\runs\R2-T1-20261224-092116-b175e0\run.json (보냄 20,997,229, ACK 20,887,215, 실패 0)
Finished · 보냄 20,997,229 · 초당 0 · 실패 0
경고: 1–5 시계 차 -458.6 ms (5번 − 1번)
R2-T1-20261224-092116-b175e0 · 시험 1 · 보냄 20997229 / 실패 0 / 3번 받음 None / 5번 받음 15913085 · 무효 · 송신이 Completed가 아닙니다: Failed; 송신 최대 지연이 5000 ms를 넘었습니다
시험 창 채점 폴더: D:\vantiq\[ver.2 PoC] sender 파일\PC5_window-A2D-20261223a\vantiq-pc5-window-A2D\PC5_relay\score2\R2-T1-20261224-092116-b175e0
5번 수신 결과 폴더: D:\vantiq\[ver.2 PoC] sender 파일\PC5_window-A2D-20261223a\vantiq-pc5-window-A2D\PC5_relay\results2\R2-T1-20261224-092116-b175e0
지연 기준: ClosedBy=next 묶음의 (ProcessedAt 또는 BuiltAt) − PeriodEnd, 1–5 시계 차 보정. 시험 2의 P6 지연(ReceivedAt 기준)과는 재는 끝점이 다릅니다
무효: T1C6 1→5 · R2-T1-20261224-092116-b175e0 · 보냄 20,997,229(실패 0) · 5번 받음 15,913,085 · 묶음 대조 안 함 · 이벤트 대조 안 함 · 지연 p95 처리 완료 999,622 ms · 묶음 닫음 999,622 ms · 송신이 Completed가 아닙니다: Failed; 송신 최대 지연이 5000 ms를 넘었습니다 — 다음: 위 폴더 2개를 SmartGate에 보낸 뒤 1번 PC의 14_K1_collect_pc1.bat
����Ϸ��� �ƹ� Ű�� �����ʽÿ� . . . 
```

### C7 — T1_C7_1to5.bat (R2-T1-20261224-094814-c88111)

- 판정: 무효
- 보냄 25,197,712 / 실패 0 / 5번 받음 13,958,236
- 사유: 송신이 Completed가 아닙니다: Stopped; 송신 최대 지연이 5000 ms를 넘었습니다

핵심 로그 (원본 출력 끝부분):

```
결과: C:\vantiq\vantiq-mockdata-A2B\mock-sender\runs\R2-T1-20261224-094814-c88111\shards\6of7\run.json (보냄 3,509,873, ACK 3,474,271, 실패 0)
Sending · 보냄 25,197,712 · 초당 0 · 실패 0
결과: C:\vantiq\vantiq-mockdata-A2B\mock-sender\runs\R2-T1-20261224-094814-c88111\shards\0of7\run.json (보냄 3,639,119, ACK 3,590,460, 실패 0)
전체 결과: C:\vantiq\vantiq-mockdata-A2B\mock-sender\runs\R2-T1-20261224-094814-c88111\run.json (보냄 25,197,712, ACK 24,967,819, 실패 0)
Finished · 보냄 25,197,712 · 초당 0 · 실패 0
경고: 1–5 시계 차 -448.8 ms (5번 − 1번)
R2-T1-20261224-094814-c88111 · 시험 1 · 보냄 25197712 / 실패 0 / 3번 받음 None / 5번 받음 13958236 · 무효 · 송신이 Completed가 아닙니다: Stopped; 송신 최대 지연이 5000 ms를 넘었습니다
시험 창 채점 폴더: D:\vantiq\[ver.2 PoC] sender 파일\PC5_window-A2D-20261223a\vantiq-pc5-window-A2D\PC5_relay\score2\R2-T1-20261224-094814-c88111
5번 수신 결과 폴더: D:\vantiq\[ver.2 PoC] sender 파일\PC5_window-A2D-20261223a\vantiq-pc5-window-A2D\PC5_relay\results2\R2-T1-20261224-094814-c88111
지연 기준: ClosedBy=next 묶음의 (ProcessedAt 또는 BuiltAt) − PeriodEnd, 1–5 시계 차 보정. 시험 2의 P6 지연(ReceivedAt 기준)과는 재는 끝점이 다릅니다
무효: T1C7 1→5 · R2-T1-20261224-094814-c88111 · 보냄 25,197,712(실패 0) · 5번 받음 13,958,236 · 묶음 대조 안 함 · 이벤트 대조 안 함 · 지연 p95 처리 완료 785,003 ms · 묶음 닫음 784,996 ms · 송신이 Completed가 아닙니다: Stopped; 송신 최대 지연이 5000 ms를 넘었습니다 — 다음: 위 폴더 2개를 SmartGate에 보낸 뒤 1번 PC의 14_K1_collect_pc1.bat
����Ϸ��� �ƹ� Ű�� �����ʽÿ� . . . 
```
