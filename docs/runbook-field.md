# 현장 런북 — receiver + sim (수동 작업 없이 run.bat만)

두 프로세스만 켜면 수신·중계·판단·표시·기록·증거수집이 자동입니다.
별도 명령 실행은 없습니다.

## 켜는 순서

1. **receiver**: `vantiq-receiver\run.bat`
   - 8080(시험1 REST) · 8081(시험2 REST, keep-alive 65s) · 8090 제어(127.0.0.1)
   - 로그: `results\receiver.log`, 기록: `results\<RunId>\` (RESULTS_DIR2로 변경 가능)
   - 확인: 브라우저/터미널에서 `http://127.0.0.1:8090/checks` → brokers/sim/spool 도달
2. **sim**: `vantiq-isaacsim\run.bat` (viewer)
   - `.env` 기준: product 3000, autostart, evidence runtime ON,
     sim 내부판단 OFF(시험2 프로파일), measurement ON, sim_events 기록 ON
   - 확인: `http://127.0.0.1:3000/api/health`
3. **시험창**: 순서대로 /run/start → Ready → 송신 시작 (SmartGate 시험창 소관)
4. 종료: /run/end → Totals 기록 + sim 증거가 `<RunId>\evidence\`에 자동 수집됨

## 기록이 자동으로 남는 것

| 위치 | 파일 |
|---|---|
| receiver `results/<RunId>/` | arrivals, counts(1초), events, events_dup, bundles, bundles_dup, errors, cpu, run.json |
| receiver `results/<RunId>/evidence/` | manifest.json + sim 세션(trace/agg/change/session), sim_events(구간절단), receiver.log, diag tail |
| sim `results/<experiment>/` | measurement agg/trace/change/session (샘플링 1/100) |
| sim 루트 | vantiq_diag.log, vantiq_slow.log, vantiq_backpressure.log, results/sim_events.jsonl |

`nostart/`가 아니라 `nostart-<시각>` 폴더에 회차 전 트래픽이 기록됩니다.

## 모드별 설정 (필요할 때만)

| 모드 | sim `.env` | 비고 |
|---|---|---|
| 시험2 (1→3→5, 기본) | `VANTIQ_GATEWAY_JUDGE=0` | PC3 판정만 사용. sim 재판단 없음 |
| 시험1 (1→5 직접) | `VANTIQ_GATEWAY_JUDGE=1` | receiver는 무판단이므로 sim이 판단 |
| 표시 전용 (action 끄기) | `VANTIQ_EQUIPMENT_RUNTIME=0` | 기본값 1 = 판정 이벤트가 장비 구동까지 실행 |
| 단계 1~2 정밀기록 | receiver `.env` `RECEIVER_ARRIVALS_EVERY=1` | 고부하 구간에서는 100으로 복귀(§6.2) |

설정 변경 후에는 해당 프로세스를 재시작하세요 (sim은 Kit 재시작).

## 문제 발생 시

- `/checks`로 브로커·sim 도달부터 확인. lane이 죽으면 `results\receiver.log`에 ERROR가 남습니다.
- spool이 쌓이면: sim(3000)이 떠 있는지 확인. spool 상한(기본 50만 행)에 닿으면
  lane이 멈춰 브로커가 보관합니다(유실 아님). sim을 살리면 자동으로 전송 재개.
- 수동 증거 수집: `.venv\Scripts\python.exe tools\collect_evidence.py <RunId>`
- 부하 점검: `.venv\Scripts\python.exe tools\load_probe.py --rate 50 --duration 10`
