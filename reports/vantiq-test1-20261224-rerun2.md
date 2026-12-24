# vantiq-test1 재재실행 보고서 — 2026-12-24

- 실행 순서: T0 → T1_W7 → T1_C5 → T1_C6 → T1_C7 (PC5_relay 배치 파일)
- receiver: 사용자 실행 프로세스 유지 (08:38 기동본, 다중 프로세스 워커 포함 코드)
- sim은 꺼진 상태였다. 전송(sent)은 0이고 미전송분은 메모리 TTL(60초)로 만료됐다.
- C7은 송신 속도가 크게 떨어져 약 80% 지점에서 중단 신호로 정리했다.
- 원본 단계 로그: `reports/t1-logs-20261224-rerun2/` 아래 파일 참조

## 요약 표

| 단계 | 배치 | RunId | 보냄 | ACK | 5번 받음 | 프로토콜별 받음 | 판정 | 시계 차 |
|---|---|---|---:|---:|---:|---|---:|---:|
| T0 | T0_check_test1.bat | R2-T1-20261224-123744-30b65e | 188 | 188 | 188 | Kafka 110 · MQTT 64 · REST 14 | 통과 | -485.45361328125ms |
| W7 | T1_W7_1to5.bat | R2-T1-20261224-123842-f0e13b | 11,000,774 | 10,829,989 | 10,830,009 | Kafka 10,648,385 · MQTT 0 · REST 181,624 | 무효 | -541.369140625ms |
| C5 | T1_C5_1to5.bat | R2-T1-20261224-125731-025a37 | 15,541,652 | 15,454,209 | 11,980,672 | Kafka 11,328,202 · MQTT 563,706 · REST 88,764 | 무효 | -537.395263671875ms |
| C6 | T1_C6_1to5.bat | R2-T1-20261224-131715-a8cd59 | 20,997,229 | 20,885,321 | 16,114,591 | Kafka 15,377,354 · MQTT 623,005 · REST 114,232 | 무효 | -558.747802734375ms |
| C7 | T1_C7_1to5.bat | R2-T1-20261224-134058-17983c | 25,448,283 | 25,226,590 | 12,482,079 | Kafka 12,144,866 · MQTT 274,012 · REST 63,201 | 무효 | -562.250244140625ms |

5번 받음의 단위는 표본 수다. 프로토콜별 분해는 receiver `run.json`의 Totals 기준이다.
프로토콜별 보냄은 카탈로그 신호율 기반 계획 추정치이며, ACK는 프로토콜별로 기록되지 않는다(총계만 존재).

## 단계별 결과

### T0 — T0_check_test1.bat (R2-T1-20261224-123744-30b65e)

- 판정: 통과
- 보냄 188 / ACK 188 / 실패 0 / 5번 받음 188

| 프로토콜 | 보냄 (계획 추정) | ACK | 받은 양 |
|---|---:|---|---:|
| Kafka | 105 | 미기록 | 110 |
| MQTT | 60 | 미기록 | 64 |
| REST | 4 | 미기록 | 14 |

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

### W7 — T1_W7_1to5.bat (R2-T1-20261224-123842-f0e13b)

- 판정: 무효
- 보냄 11,000,774 / ACK 10,829,989 / 실패 0 / 5번 받음 10,830,009
- 사유: 송신이 Completed가 아닙니다: Failed; 송신 최대 지연이 5000 ms를 넘었습니다

| 프로토콜 | 보냄 (계획 추정) | ACK | 받은 양 |
|---|---:|---|---:|
| Kafka | 10,627,200 | 미기록 | 10,648,385 |
| MQTT | 0 | 미기록 | 0 |
| REST | 347,760 | 미기록 | 181,624 |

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

### C5 — T1_C5_1to5.bat (R2-T1-20261224-125731-025a37)

- 판정: 무효
- 보냄 15,541,652 / ACK 15,454,209 / 실패 0 / 5번 받음 11,980,672
- 사유: 송신이 Completed가 아닙니다: Failed; 송신 최대 지연이 5000 ms를 넘었습니다

| 프로토콜 | 보냄 (계획 추정) | ACK | 받은 양 |
|---|---:|---|---:|
| Kafka | 11,302,800 | 미기록 | 11,328,202 |
| MQTT | 4,019,400 | 미기록 | 563,706 |
| REST | 173,880 | 미기록 | 88,764 |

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

### C6 — T1_C6_1to5.bat (R2-T1-20261224-131715-a8cd59)

- 판정: 무효
- 보냄 20,997,229 / ACK 20,885,321 / 실패 0 / 5번 받음 16,114,591
- 사유: 송신이 Completed가 아닙니다: Failed; 송신 최대 지연이 5000 ms를 넘었습니다

| 프로토콜 | 보냄 (계획 추정) | ACK | 받은 양 |
|---|---:|---|---:|
| Kafka | 15,343,200 | 미기록 | 15,377,354 |
| MQTT | 5,370,000 | 미기록 | 623,005 |
| REST | 222,960 | 미기록 | 114,232 |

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

### C7 — T1_C7_1to5.bat (R2-T1-20261224-134058-17983c)

- 판정: 무효
- 보냄 25,448,283 / ACK 25,226,590 / 실패 0 / 5번 받음 12,482,079
- 사유: 송신이 Completed가 아닙니다: Stopped; 송신 최대 지연이 5000 ms를 넘었습니다

| 프로토콜 | 보냄 (계획 추정) | ACK | 받은 양 |
|---|---:|---|---:|
| Kafka | 23,013,600 | 미기록 | 12,144,866 |
| MQTT | 8,038,800 | 미기록 | 274,012 |
| REST | 347,760 | 미기록 | 63,201 |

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
