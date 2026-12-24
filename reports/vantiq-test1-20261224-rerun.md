# vantiq-test1 재실행 보고서 — 2026-12-24

- 실행 순서: T0 → T1_W7 → T1_C5 → T1_C6 → T1_C7 (PC5_relay 배치 파일)
- receiver: 사용자 실행 프로세스 유지 (08:38 기동본, 스트라이프 수정 포함 코드)
- sim은 꺼진 상태였다. 전송(sent)은 0이고 미전송분은 메모리 TTL(60초)로 만료됐다.
- C6/C7은 1번 Kafka 브로커 단절로 시작 전에 막혔다 (아래 참조).
- 원본 단계 로그: `reports/t1-logs-20261224-rerun/` 아래 파일 참조

## 요약 표

| 단계 | 배치 | RunId | 보냄 | ACK | 5번 받음 | 프로토콜별 받음 | 판정 | 시계 차 |
|---|---|---|---:|---:|---:|---|---:|---:|
| T0 | T0_check_test1.bat | R2-T1-20261224-084014-66b5bc | 188 | 188 | 188 | Kafka 110 · MQTT 64 · REST 14 | 통과 | -480.17626953125ms |
| W7 | T1_W7_1to5.bat | R2-T1-20261224-084110-28d526 | 11,000,774 | 10,829,894 | 10,829,916 | Kafka 10,648,385 · MQTT 0 · REST 181,531 | 무효 | -480.310546875ms |
| C5 | T1_C5_1to5.bat | R2-T1-20261224-090030-05d3c4 | 15,541,652 | 15,453,870 | 11,826,429 | Kafka 11,328,202 · MQTT 409,801 · REST 88,426 | 무효 | -469.62939453125ms |
| C6 | T1_C6_1to5.bat | - | - | - | - | - | 시작 못 함 (브로커 단절) | - |
| C7 | T1_C7_1to5.bat | - | - | - | - | - | 시작 못 함 (브로커 단절) | - |

5번 받음의 단위는 표본 수다. 프로토콜별 분해는 receiver `run.json`의 Totals 기준이다.

## 단계별 결과

### T0 — T0_check_test1.bat (R2-T1-20261224-084014-66b5bc)

- 판정: 통과
- 보냄 188 / ACK 188 / 실패 0 / 5번 받음 188

핵심 로그 (원본 출력 끝부분):

```
Sending · 보냄 0 · 초당 0 · 실패 0
Sending · 보냄 0 · 초당 0 · 실패 0
Sending · 보냄 0 · 초당 0 · 실패 0
결과: C:\vantiq\vantiq-mockdata-A2B\mock-sender\runs\R2-T1-20261224-111000-86cc19\run.json (보냄 188, ACK 188, 실패 0)
Finished · 보냄 188 · 초당 0 · 실패 0
경고: 1–5 시계 차 -428.2 ms (5번 − 1번)
R2-T1-20261224-111000-86cc19 · 시험 1 · 보냄 188 / 실패 0 / 3번 받음 None / 5번 받음 188 · 통과
시험 창 채점 폴더: D:\vantiq\[ver.2 PoC] sender 파일\PC5_window-A2D-20261223a\vantiq-pc5-window-A2D\PC5_relay\score2\R2-T1-20261224-111000-86cc19
5번 수신 결과 폴더: D:\vantiq\[ver.2 PoC] sender 파일\PC5_window-A2D-20261223a\vantiq-pc5-window-A2D\PC5_relay\results2\R2-T1-20261224-111000-86cc19
지연 기준: ClosedBy=next 묶음의 (ProcessedAt 또는 BuiltAt) − PeriodEnd, 1–5 시계 차 보정. 시험 2의 P6 지연(ReceivedAt 기준)과는 재는 끝점이 다릅니다
정상: T0 1→5 · R2-T1-20261224-111000-86cc19 · 보냄 188(실패 0) · 5번 받음 188 · 묶음 3개(정답 3개 중 같음 3 · 다름 0 · 빠짐 0 · 더 나옴 0) · 이벤트 정답 0건 중 같음 0 · 다름 0 · 빠짐 0 · 더 나옴 0 · 지연 p95 처리 완료 확인 못 함 · 묶음 닫음 확인 못 함 — 다음: T1_W7_1to5.bat
����Ϸ��� �ƹ� Ű�� �����ʽÿ� . . . 
```

### W7 — T1_W7_1to5.bat (R2-T1-20261224-084110-28d526)

- 판정: 무효
- 보냄 11,000,774 / ACK 10,829,894 / 실패 0 / 5번 받음 10,829,916
- 사유: 송신이 Completed가 아닙니다: Failed; 송신 최대 지연이 5000 ms를 넘었습니다

핵심 로그 (원본 출력 끝부분):

```
Sending · 보냄 11,000,774 · 초당 0 · 실패 0
결과: C:\vantiq\vantiq-mockdata-A2B\mock-sender\runs\R2-T1-20261224-111056-157f2f\shards\1of3\run.json (보냄 3,700,145, ACK 3,636,442, 실패 0)
Sending · 보냄 11,000,774 · 초당 0 · 실패 0
전체 결과: C:\vantiq\vantiq-mockdata-A2B\mock-sender\runs\R2-T1-20261224-111056-157f2f\run.json (보냄 11,000,774, ACK 10,828,746, 실패 0)
Finished · 보냄 11,000,774 · 초당 0 · 실패 0
경고: 1–5 시계 차 -414.8 ms (5번 − 1번)
R2-T1-20261224-111056-157f2f · 시험 1 · 보냄 11000774 / 실패 0 / 3번 받음 None / 5번 받음 10828766 · 무효 · 송신이 Completed가 아닙니다: Failed; 송신 최대 지연이 5000 ms를 넘었습니다
시험 창 채점 폴더: D:\vantiq\[ver.2 PoC] sender 파일\PC5_window-A2D-20261223a\vantiq-pc5-window-A2D\PC5_relay\score2\R2-T1-20261224-111056-157f2f
5번 수신 결과 폴더: D:\vantiq\[ver.2 PoC] sender 파일\PC5_window-A2D-20261223a\vantiq-pc5-window-A2D\PC5_relay\results2\R2-T1-20261224-111056-157f2f
지연 기준: ClosedBy=next 묶음의 (ProcessedAt 또는 BuiltAt) − PeriodEnd, 1–5 시계 차 보정. 시험 2의 P6 지연(ReceivedAt 기준)과는 재는 끝점이 다릅니다
무효: T1W7 1→5 · R2-T1-20261224-111056-157f2f · 보냄 11,000,774(실패 0) · 5번 받음 10,828,766 · 묶음 대조 안 함 · 이벤트 대조 안 함 · 지연 p95 처리 완료 470,058 ms · 묶음 닫음 470,052 ms · 송신이 Completed가 아닙니다: Failed; 송신 최대 지연이 5000 ms를 넘었습니다 — 다음: 위 폴더 2개를 SmartGate에 보낸 뒤 1번 PC의 14_K1_collect_pc1.bat
����Ϸ��� �ƹ� Ű�� �����ʽÿ� . . . 
```

### C5 — T1_C5_1to5.bat (R2-T1-20261224-090030-05d3c4)

- 판정: 무효
- 보냄 15,541,652 / ACK 15,453,870 / 실패 0 / 5번 받음 11,826,429
- 사유: 송신이 Completed가 아닙니다: Failed; 송신 최대 지연이 5000 ms를 넘었습니다

핵심 로그 (원본 출력 끝부분):

```
결과: C:\vantiq\vantiq-mockdata-A2B\mock-sender\runs\R2-T1-20261224-113140-cb228e\shards\0of4\run.json (보냄 3,936,007, ACK 2,863,753, 실패 525,577)
Sending · 보냄 15,541,652 · 초당 0 · 실패 2,055,933
%3|1798080409.501|FAIL|send2-R2-T1-20261224-113140-cb228e-s0of4#producer-1| [thrd:127.0.0.1:9092/bootstrap]: 127.0.0.1:9092/bootstrap: Connect to ipv4#127.0.0.1:9092 failed: Unknown error (after 2041ms in state CONNECT)
전체 결과: C:\vantiq\vantiq-mockdata-A2B\mock-sender\runs\R2-T1-20261224-113140-cb228e\run.json (보냄 15,541,652, ACK 11,326,186, 실패 2,055,933)
Finished · 보냄 15,541,652 · 초당 0 · 실패 2,055,933
경고: 1–5 시계 차 -415.8 ms (5번 − 1번)
R2-T1-20261224-113140-cb228e · 시험 1 · 보냄 15541652 / 실패 2055933 / 3번 받음 None / 5번 받음 7836460 · 무효 · 송신이 Completed가 아닙니다: Failed; 송신 최대 지연이 5000 ms를 넘었습니다
시험 창 채점 폴더: D:\vantiq\[ver.2 PoC] sender 파일\PC5_window-A2D-20261223a\vantiq-pc5-window-A2D\PC5_relay\score2\R2-T1-20261224-113140-cb228e
5번 수신 결과 폴더: D:\vantiq\[ver.2 PoC] sender 파일\PC5_window-A2D-20261223a\vantiq-pc5-window-A2D\PC5_relay\results2\R2-T1-20261224-113140-cb228e
지연 기준: ClosedBy=next 묶음의 (ProcessedAt 또는 BuiltAt) − PeriodEnd, 1–5 시계 차 보정. 시험 2의 P6 지연(ReceivedAt 기준)과는 재는 끝점이 다릅니다
무효: T1C5 1→5 · R2-T1-20261224-113140-cb228e · 보냄 15,541,652(실패 2,055,933) · 5번 받음 7,836,460 · 묶음 대조 안 함 · 이벤트 대조 안 함 · 지연 p95 처리 완료 476,062 ms · 묶음 닫음 476,062 ms · 송신이 Completed가 아닙니다: Failed; 송신 최대 지연이 5000 ms를 넘었습니다 — 다음: 위 폴더 2개를 SmartGate에 보낸 뒤 1번 PC의 14_K1_collect_pc1.bat
����Ϸ��� �ƹ� Ű�� �����ʽÿ� . . . 
```

### C6 — T1_C6_1to5.bat

1번 Kafka 브로커 단절로 준비 점검에서 시작하지 못했다.

핵심 로그 (원본 출력 끝부분):

```
[5번 옴니버스 PC에서 실행하는 파일입니다 — 시험 1(1→5), 3번은 쓰지 않습니다]
T1-C6 — 시험 1: 430대·10분
먼저 켜 둘 것: 5번 수신 프로그램(JSFLUX), 1번 broker(C:\vantiq\vantiq-mockdata\PC1_sender\D0_broker.bat(1차 폴더)), 1번 T1_test_agent2.bat 창(1번 settings.bat의 PC_B는 이 5번 PC 주소)
설비 430대 · Kafka 285 / MQTT 119 / REST 26
1번 broker Kafka 192.168.0.169:9092 — 연결 안 됨
1번 broker MQTT 192.168.0.169:1883 — 연결됨
시작하지 못했습니다: T1C6 1→5 · 1번 broker(Kafka)에 닿지 않습니다. 1번 PC에서 C:\vantiq\vantiq-mockdata\PC1_sender\D0_broker.bat(1차 폴더)과 같은 폴더의 D0a_firewall_admin.bat(방화벽)을 확인하세요 — 다음: 위 이유를 고친 뒤 T1_C6_1to5.bat
����Ϸ��� �ƹ� Ű�� �����ʽÿ� . . . 
```

### C7 — T1_C7_1to5.bat

1번 Kafka 브로커 단절로 준비 점검에서 시작하지 못했다.

핵심 로그 (원본 출력 끝부분):

```
[5번 옴니버스 PC에서 실행하는 파일입니다 — 시험 1(1→5), 3번은 쓰지 않습니다]
T1-C7 — 시험 1: 전체 644대·10분
먼저 켜 둘 것: 5번 수신 프로그램(JSFLUX), 1번 broker(C:\vantiq\vantiq-mockdata\PC1_sender\D0_broker.bat(1차 폴더)), 1번 T1_test_agent2.bat 창(1번 settings.bat의 PC_B는 이 5번 PC 주소)
설비 644대 · Kafka 428 / MQTT 178 / REST 38
1번 broker Kafka 192.168.0.169:9092 — 연결 안 됨
1번 broker MQTT 192.168.0.169:1883 — 연결됨
시작하지 못했습니다: T1C7 1→5 · 1번 broker(Kafka)에 닿지 않습니다. 1번 PC에서 C:\vantiq\vantiq-mockdata\PC1_sender\D0_broker.bat(1차 폴더)과 같은 폴더의 D0a_firewall_admin.bat(방화벽)을 확인하세요 — 다음: 위 이유를 고친 뒤 T1_C7_1to5.bat
����Ϸ��� �ƹ� Ű�� �����ʽÿ� . . . 
```
