# vantiq-test1 실행 보고서 — 2026-12-23

- 실행 순서: T0 → T1_W7 → T1_C5 → T1_C6 → T1_C7 (PC5_relay 배치 파일)
- receiver: 사용자 실행 프로세스 유지 (17:13 기동본, 배치 제출 포함·스트라이프 수정 이전 코드)
- sim은 꺼진 상태였다. 전송(sent)은 0이고 미전송분은 메모리 TTL(60초)로 만료됐다.
- 원본 단계 로그: `reports/t1-logs-20261223/` 아래 파일 참조

## 요약 표

| 단계 | 배치 | RunId | 보냄 | 5번 받음 | 프로토콜별 받음 | 판정 | 시계 차 |
|---|---|---|---:|---:|---|---:|---:|
| T0 | T0_check_test1.bat | R2-T1-20261223-172726-a367e0 | 188 | 188 | Kafka 110 · MQTT 64 · REST 14 | 통과 | -86.50537109375ms |
| W7 | T1_W7_1to5.bat | R2-T1-20261223-172822-7f99af | 11,000,774 | 3,130,493 | Kafka 2,959,000 · MQTT 0 · REST 171,493 | 무효 | -87.640380859375ms |
| C5 | T1_C5_1to5.bat | R2-T1-20261223-175101-669720 | 15,541,652 | 1,483,329 | Kafka 1,255,000 · MQTT 143,303 · REST 85,026 | 무효 | -108.12109375ms |
| C6 | T1_C6_1to5.bat | R2-T1-20261223-180656-a55cab | 20,997,229 | 1,347,846 | Kafka 1,080,000 · MQTT 155,253 · REST 112,593 | 무효 | -172.2978515625ms |
| C7 | T1_C7_1to5.bat | R2-T1-20261223-182954-efc788 | 31,492,293 | 1,324,514 | Kafka 1,005,120 · MQTT 148,702 · REST 170,692 | 무효 | -215.774658203125ms |

5번 받음의 단위는 표본 수다. 프로토콜별 분해는 receiver `run.json`의 Totals 기준이다.

## 단계별 결과

### T0 — T0_check_test1.bat (R2-T1-20261223-172726-a367e0)

- 판정: 통과
- 보냄 188 / 실패 0 / 5번 받음 188

핵심 로그 (원본 출력 끝부분):

```
Sending · 보냄 0 · 초당 0 · 실패 0
Sending · 보냄 0 · 초당 0 · 실패 0
결과: C:\vantiq\vantiq-mockdata-A2B\mock-sender\runs\R2-T1-20261223-172726-a367e0\run.json (보냄 188, ACK 188, 실패 0)
Finished · 보냄 188 · 초당 0 · 실패 0
R2-T1-20261223-172726-a367e0 · 시험 1 · 보냄 188 / 실패 0 / 3번 받음 None / 5번 받음 188 · 통과
시험 창 채점 폴더: D:\vantiq\[ver.2 PoC] sender 파일\PC5_window-A2D-20261223a\vantiq-pc5-window-A2D\PC5_relay\score2\R2-T1-20261223-172726-a367e0
5번 수신 결과 폴더: D:\vantiq\[ver.2 PoC] sender 파일\PC5_window-A2D-20261223a\vantiq-pc5-window-A2D\PC5_relay\results2\R2-T1-20261223-172726-a367e0
지연 기준: ClosedBy=next 묶음의 (ProcessedAt 또는 BuiltAt) − PeriodEnd, 1–5 시계 차 보정. 시험 2의 P6 지연(ReceivedAt 기준)과는 재는 끝점이 다릅니다
정상: T0 1→5 · R2-T1-20261223-172726-a367e0 · 보냄 188(실패 0) · 5번 받음 188 · 묶음 3개(정답 3개 중 같음 3 · 다름 0 · 빠짐 0 · 더 나옴 0) · 이벤트 정답 0건 중 같음 0 · 다름 0 · 빠짐 0 · 더 나옴 0 · 지연 p95 처리 완료 확인 못 함 · 묶음 닫음 확인 못 함 — 다음: T1_W7_1to5.bat
����Ϸ��� �ƹ� Ű�� �����ʽÿ� . . . 
```

### W7 — T1_W7_1to5.bat (R2-T1-20261223-172822-7f99af)

- 판정: 무효
- 보냄 11,000,774 / 실패 0 / 5번 받음 3,130,493
- 사유: 송신이 Completed가 아닙니다: Failed; 송신 최대 지연이 5000 ms를 넘었습니다

핵심 로그 (원본 출력 끝부분):

```
Sending · 보냄 11,000,774 · 초당 0 · 실패 0
결과: C:\vantiq\vantiq-mockdata-A2B\mock-sender\runs\R2-T1-20261223-172822-7f99af\shards\1of3\run.json (보냄 3,700,145, ACK 3,632,340, 실패 0)
전체 결과: C:\vantiq\vantiq-mockdata-A2B\mock-sender\runs\R2-T1-20261223-172822-7f99af\run.json (보냄 11,000,774, ACK 10,819,862, 실패 0)
Finished · 보냄 11,000,774 · 초당 0 · 실패 0
R2-T1-20261223-172822-7f99af · 시험 1 · 보냄 11000774 / 실패 0 / 3번 받음 None / 5번 받음 3130493 · 무효 · 송신이 Completed가 아닙니다: Failed; 송신 최대 지연이 5000 ms를 넘었습니다
시험 창 채점 폴더: D:\vantiq\[ver.2 PoC] sender 파일\PC5_window-A2D-20261223a\vantiq-pc5-window-A2D\PC5_relay\score2\R2-T1-20261223-172822-7f99af
5번 수신 결과 폴더: D:\vantiq\[ver.2 PoC] sender 파일\PC5_window-A2D-20261223a\vantiq-pc5-window-A2D\PC5_relay\results2\R2-T1-20261223-172822-7f99af
지연 기준: ClosedBy=next 묶음의 (ProcessedAt 또는 BuiltAt) − PeriodEnd, 1–5 시계 차 보정. 시험 2의 P6 지연(ReceivedAt 기준)과는 재는 끝점이 다릅니다
무효: T1W7 1→5 · R2-T1-20261223-172822-7f99af · 보냄 11,000,774(실패 0) · 5번 받음 3,130,493 · 묶음 대조 안 함 · 이벤트 대조 안 함 · 지연 p95 처리 완료 794,361 ms · 묶음 닫음 794,352 ms · 송신이 Completed가 아닙니다: Failed; 송신 최대 지연이 5000 ms를 넘었습니다 — 다음: 위 폴더 2개를 SmartGate에 보낸 뒤 1번 PC의 14_K1_collect_pc1.bat
����Ϸ��� �ƹ� Ű�� �����ʽÿ� . . . 
```

### C5 — T1_C5_1to5.bat (R2-T1-20261223-175101-669720)

- 판정: 무효
- 보냄 15,541,652 / 실패 0 / 5번 받음 1,483,329
- 사유: 송신이 Completed가 아닙니다: Failed; 송신 최대 지연이 5000 ms를 넘었습니다

핵심 로그 (원본 출력 끝부분):

```
결과: C:\vantiq\vantiq-mockdata-A2B\mock-sender\runs\R2-T1-20261223-175101-669720\shards\1of4\run.json (보냄 3,916,200, ACK 3,893,404, 실패 0)
전체 결과: C:\vantiq\vantiq-mockdata-A2B\mock-sender\runs\R2-T1-20261223-175101-669720\run.json (보냄 15,541,652, ACK 15,450,472, 실패 0)
Finished · 보냄 15,541,652 · 초당 0 · 실패 0
경고: 1–5 시계 차 -108.1 ms (5번 − 1번)
R2-T1-20261223-175101-669720 · 시험 1 · 보냄 15541652 / 실패 0 / 3번 받음 None / 5번 받음 1483329 · 무효 · 송신이 Completed가 아닙니다: Failed; 송신 최대 지연이 5000 ms를 넘었습니다
시험 창 채점 폴더: D:\vantiq\[ver.2 PoC] sender 파일\PC5_window-A2D-20261223a\vantiq-pc5-window-A2D\PC5_relay\score2\R2-T1-20261223-175101-669720
5번 수신 결과 폴더: D:\vantiq\[ver.2 PoC] sender 파일\PC5_window-A2D-20261223a\vantiq-pc5-window-A2D\PC5_relay\results2\R2-T1-20261223-175101-669720
지연 기준: ClosedBy=next 묶음의 (ProcessedAt 또는 BuiltAt) − PeriodEnd, 1–5 시계 차 보정. 시험 2의 P6 지연(ReceivedAt 기준)과는 재는 끝점이 다릅니다
무효: T1C5 1→5 · R2-T1-20261223-175101-669720 · 보냄 15,541,652(실패 0) · 5번 받음 1,483,329 · 묶음 대조 안 함 · 이벤트 대조 안 함 · 지연 p95 처리 완료 694,546 ms · 묶음 닫음 694,510 ms · 송신이 Completed가 아닙니다: Failed; 송신 최대 지연이 5000 ms를 넘었습니다 — 다음: 위 폴더 2개를 SmartGate에 보낸 뒤 1번 PC의 14_K1_collect_pc1.bat
����Ϸ��� �ƹ� Ű�� �����ʽÿ� . . . 
```

### C6 — T1_C6_1to5.bat (R2-T1-20261223-180656-a55cab)

- 판정: 무효
- 보냄 20,997,229 / 실패 0 / 5번 받음 1,347,846
- 사유: 송신이 Completed가 아닙니다: Failed; 송신 최대 지연이 5000 ms를 넘었습니다

핵심 로그 (원본 출력 끝부분):

```
결과: C:\vantiq\vantiq-mockdata-A2B\mock-sender\runs\R2-T1-20261223-180656-a55cab\shards\3of5\run.json (보냄 4,157,745, ACK 4,135,114, 실패 0)
전체 결과: C:\vantiq\vantiq-mockdata-A2B\mock-sender\runs\R2-T1-20261223-180656-a55cab\run.json (보냄 20,997,229, ACK 20,883,682, 실패 0)
Finished · 보냄 20,997,229 · 초당 0 · 실패 0
경고: 1–5 시계 차 -172.3 ms (5번 − 1번)
R2-T1-20261223-180656-a55cab · 시험 1 · 보냄 20997229 / 실패 0 / 3번 받음 None / 5번 받음 1347846 · 무효 · 송신이 Completed가 아닙니다: Failed; 송신 최대 지연이 5000 ms를 넘었습니다
시험 창 채점 폴더: D:\vantiq\[ver.2 PoC] sender 파일\PC5_window-A2D-20261223a\vantiq-pc5-window-A2D\PC5_relay\score2\R2-T1-20261223-180656-a55cab
5번 수신 결과 폴더: D:\vantiq\[ver.2 PoC] sender 파일\PC5_window-A2D-20261223a\vantiq-pc5-window-A2D\PC5_relay\results2\R2-T1-20261223-180656-a55cab
지연 기준: ClosedBy=next 묶음의 (ProcessedAt 또는 BuiltAt) − PeriodEnd, 1–5 시계 차 보정. 시험 2의 P6 지연(ReceivedAt 기준)과는 재는 끝점이 다릅니다
무효: T1C6 1→5 · R2-T1-20261223-180656-a55cab · 보냄 20,997,229(실패 0) · 5번 받음 1,347,846 · 묶음 대조 안 함 · 이벤트 대조 안 함 · 지연 p95 처리 완료 877,196 ms · 묶음 닫음 877,167 ms · 송신이 Completed가 아닙니다: Failed; 송신 최대 지연이 5000 ms를 넘었습니다 — 다음: 위 폴더 2개를 SmartGate에 보낸 뒤 1번 PC의 14_K1_collect_pc1.bat
����Ϸ��� �ƹ� Ű�� �����ʽÿ� . . . 
```

### C7 — T1_C7_1to5.bat (R2-T1-20261223-182954-efc788)

- 판정: 무효
- 보냄 31,492,293 / 실패 0 / 5번 받음 1,324,514
- 사유: 송신이 Completed가 아닙니다: Failed; 송신 최대 지연이 5000 ms를 넘었습니다

핵심 로그 (원본 출력 끝부분):

```
결과: C:\vantiq\vantiq-mockdata-A2B\mock-sender\runs\R2-T1-20261223-182954-efc788\shards\0of7\run.json (보냄 4,549,376, ACK 4,507,250, 실패 0)
전체 결과: C:\vantiq\vantiq-mockdata-A2B\mock-sender\runs\R2-T1-20261223-182954-efc788\run.json (보냄 31,492,293, ACK 31,310,577, 실패 0)
Finished · 보냄 31,492,293 · 초당 0 · 실패 0
경고: 1–5 시계 차 -215.8 ms (5번 − 1번)
R2-T1-20261223-182954-efc788 · 시험 1 · 보냄 31492293 / 실패 0 / 3번 받음 None / 5번 받음 1324514 · 무효 · 송신이 Completed가 아닙니다: Failed; 송신 최대 지연이 5000 ms를 넘었습니다
시험 창 채점 폴더: D:\vantiq\[ver.2 PoC] sender 파일\PC5_window-A2D-20261223a\vantiq-pc5-window-A2D\PC5_relay\score2\R2-T1-20261223-182954-efc788
5번 수신 결과 폴더: D:\vantiq\[ver.2 PoC] sender 파일\PC5_window-A2D-20261223a\vantiq-pc5-window-A2D\PC5_relay\results2\R2-T1-20261223-182954-efc788
지연 기준: ClosedBy=next 묶음의 (ProcessedAt 또는 BuiltAt) − PeriodEnd, 1–5 시계 차 보정. 시험 2의 P6 지연(ReceivedAt 기준)과는 재는 끝점이 다릅니다
무효: T1C7 1→5 · R2-T1-20261223-182954-efc788 · 보냄 31,492,293(실패 0) · 5번 받음 1,324,514 · 묶음 대조 안 함 · 이벤트 대조 안 함 · 지연 p95 처리 완료 1,067,968 ms · 묶음 닫음 1,067,953 ms · 송신이 Completed가 아닙니다: Failed; 송신 최대 지연이 5000 ms를 넘었습니다 — 다음: 위 폴더 2개를 SmartGate에 보낸 뒤 1번 PC의 14_K1_collect_pc1.bat
����Ϸ��� �ƹ� Ű�� �����ʽÿ� . . . 
```

## 비고

- W7/C5/C6/C7 모두 `Outcome=Failed`(ACK 미완료)와
  `송신 최대 지연 5,000ms 초과`로 무효 판정을 받았다.
  대조 단계에 도달하지 못했으므로 묶음 대조 결과는 없다.
- 현장 수신 속도는 단계가 커질수록 송신 속도를 크게 밑돌았다
  (C7: 보냄 31,492,293건 중 받음 1,324,514건, 4.2%).
- 프로파일링(py-spy, C7 부스트 중 60초): 샘플의 약 43%가
  `_track_message` 안에 있었고, 세 공급 스레드가 전부 같은
  전역 락에서 기다리는 스택이었다. 스트라이프 락 수정은
  이 회차들 이후에 적용됐으며 재실행 시 검증이 필요하다.
