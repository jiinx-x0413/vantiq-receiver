# Measurement

Independent measurement module. Existing behavior is unchanged unless
`MEASUREMENT_ENABLED=1` is set.

## Enable

```powershell
$env:MEASUREMENT_ENABLED = "1"
$env:HOST_ID = "relay-pc"
$env:MEASUREMENT_OUT_DIR = "D:/meas/relay"
```

또는 `.env` 파일에 직접 추가해도 된다.

```ini
MEASUREMENT_ENABLED=1
HOST_ID=relay-pc
MEASUREMENT_OUT_DIR=D:/meas/relay
```

실제 환경 변수가 `.env`보다 우선한다. `HOST_ID`는 로그를 합칠 때
PC를 구분하는 이름이다. 비워 두면 PC의 호스트명을 쓴다.

## What is recorded

All records land in `trace.jsonl` as they happen, with `mono_ns` and
`utc` stamps on every line. Each sent batch writes a `send_batch`
record carrying its `batch_id`. Sim writes a matching `ingest_batch`
record for the same `batch_id`, so the two files join without clock
math across hosts. `send_batch` stamps the POST attempt start (not
completion): Sim stamps receipt, so `sim_utc - relay_utc` is transit.
Stamping completion would make every transit negative by one POST.

- Receive counts per `_ingest_point` (post-publish).
- Send, fail, and retry counts per terminal transport outcome.
- `p50/p95/p99` from a fixed-bucket histogram only, always with `n`.
- Trace sampling is deterministic on `message_id` (`sha256 mod 100 == 0`).
  Rejects and markers are always written.
- Missing values are stored as `null`, never `0`.
- `event_time`이 정수 ms로 들어오면 UTC 문자열로 바꿔서 저장한다.
- `maybe_agg()`는 최대 1초에 한 번 `agg` 레코드를 남긴다. `force=True`로 강제할 수 있다.
  summary 루프가 매 틱 호출하므로 gateway 모드에서도 주기 `agg`가 남는다
  (generate 모드의 pump 호출과 중복돼도 1초 게이트라 한 번만 난다).
- 매 summary 틱마다 터미널 표와 같은 숫자를 `trace.jsonl`에 `kind: "summary"` 행으로
  남긴다. 누적값은 기존 카운터 이름(`received`, `sent` 등), 구간값은
  `*_delta`, 게이지는 `depth`/`tps`/`p95_ms`/`anomaly`, 맥락은
  `mode`/`protocol`/`src`/`db`/`out`/`interval_s`다. 화면 숫자는 파일에서 재계산된다.
  gateway 레인은 kafka+mqtt+rest 3개를 동시에 듣는 혼합 레인이라 `src`는
  `kafka,mqtt,rest@<host>`(브로커가 다르면 각각 표기), `protocol`도
  `kafka,mqtt,rest`다. 개별 건의 귀속은 `kind: "receive"` / `latency` 행의
  단일 `protocol` 값(`kafka` | `mqtt` | `rest` | `vantiq`)으로 구분한다.
  `vantiq`은 Vantiq-edge(1->3->5) 파이프라인 전체를 묶은 네 번째 입력이다.
- `kind: "receive"` 행은 `protocol`을 함께 싣는다. 어느 프로토콜로 들어왔는지
  null이 아니라 단일 값으로 남는다. DB 단계(`postgres_save`/`postgres_load`)
  latency 행의 `protocol`은 해당 없음(null)이 정상이다.
- 파일 레코드에는 `dropped_internal`이 항상 들어간다.
- 송신 envelope에 `experiment_id`와 `process_session_id`를 실어 보낸다.
  받는 쪽이 있으면 공유 실험 ID로 합류한다.
- 의도적 탈락(`filtered`): quarantine(orphan-equipment)·dedup 등 사유별
  `filtered_<reason>` + 합계 `filtered`. trace 행은 남기지 않는다(카운터만).
- 장비 커버리지: ingest에서 본 장비 distinct 수 `equipment_seen_distinct`
  (+ cap 20만 초과 시 `equipment_seen_truncated=1`). 매핑 분모로 쓴다.
- 필수신호: `configs/required_signals.yaml` 카탈로그에 든 (장비타입, 신호)
  조합만 `required_delivered` +1. 카탈로그 부재/파손이면 조용히 비활성.
  `REQUIRED_SIGNALS_PATH`로 경로를 바꿀 수 있다.
- 시계 불확실도 `clock_uncertainty_ms`: 기본 `null`. `NTP_HOST`를 주면
  시작 시 1회 SNTP로 upper bound(`|offset|+rtt/2`, ms)를 재고, 실패해도
  `null`로 둔다(fail-open). `NTP_TIMEOUT_S` 기본 2.0초(0.1~10).
- `snapshot()`/`agg`/`agg_final`에는 위 카운터가 그대로 실린다.

## Facade use

```python
from app.services.measurement import measurement

measurement().initialize(project="relayserver", host_id="host-01", enabled=True)
measurement().record_receive(message_id="...", event_time=None, bytes_in=0)
measurement().observe_duration("send", 0.012)
snap = measurement().snapshot()
manifest = measurement().shutdown()
```

Existing code must call only the facade. Never import `measurement._*`.

## Files

`data/measurements/<experiment>/<project>/<host>/<session>/`
holds `trace`, `reject`, `marker`, `agg`, `session` JSONL plus
`manifest.json` on shutdown. Unknown values stay `null` so a later
PC can join on `experiment_id`, `message_id`, and `trace_id`.

## Tests

```powershell
.\.venv\Scripts\python.exe -m pytest tests/measure -q
```
