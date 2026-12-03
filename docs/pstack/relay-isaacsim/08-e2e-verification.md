# E2E verification: relay to Isaac Sim

Executed against the real code. Anything not run is marked BLOCKED
or NOT APPLICABLE, never PASS. The Windows side (product server, Kit,
browser) stayed unreachable for the whole stage, so every claim that
needs it is blocked with evidence, not assumed.

## 1. Execution environment

- Relay host: WSL2, 32 cores, idle. Relay source at the local commit
  `2c967cb` including the new data-generation package.
- Ingest target for the live leg: a local stdlib blackhole returning
  202 with ingest-shaped acks. The configured Windows target
  `172.21.16.1:3000` never answered (TCP timeout, three probes).
- Relay ran with `PRODUCT_INGEST_URL` overridden by environment to the
  blackhole. No repo file was changed for this. The `.env` on disk
  still points at the Windows gateway.
- Blackhole and relay processes were stopped after the runs. Relay
  shut down cleanly with a bounded-drain manifest, no hang.

## 2. Scenarios

### A. Normal data receipt: PARTIAL

- Generation through the new path: PASS. Facade initialized from
  the real 2.3 MB YAML, 10302 streams, first tick 6869 points.
- Transport through the new wiring: PASS. 241 plus 172 POSTs, all
  202, zero failed, zero retried while the receiver was up.
- Isaac-side validation of real facade output: PASS. Five wire
  messages built from live points passed
  `validate_ingest_envelope` unchanged.
- Kit receive, USD mapping, UI detail update: BLOCKED, server down.
- USD object update: NOT APPLICABLE by design. Relay values never
  write prims. Mapping is the registry known-ids gate, unit tested.

### B. Multiple equipment at once: PASS

- Facade exposes 10302 streams across 644 equipment live.
- Wire messages carry per-stream identity, validated unchanged.
- Tick merge keeps per-equipment separation, covered by unit tests.

### C. Per-signal intervals: PASS

- A tick at 2000 ms produced 6869 of 10302 points, so intervals gate
  emission instead of flooding every tick.
- Timestamps arrive RFC3339, sequences start at 0 and rise.
  Monotonic seq is pinned by the existing provider tests.

### D. UI selection: code verified, live BLOCKED

- `?asset_id=` returns exactly the selected machine with the
  snapshot seq, pinned by contract test.
- Detail seq guard and selected-only fetch are reviewed code plus
  node-pinned pure functions. No browser exists here to click.

### E. Anomalies

- Unknown equipment id: PASS. Unit tests plus tight-boundary 400s
  with nothing stored.
- Duplicate id: PASS. Deduped at ingest, runtime, inbox, and log.
- Malformed payload: PASS. 400 with per-message detail.
- Disconnect: PASS, live. Blackhole killed mid-run: sends froze,
  retries rose, process stayed alive, zero failures counted.
  Blackhole restarted: sends resumed exactly by the new request
  count, no duplicates delivered twice.
- Queue overflow: PASS, live. Transport queue pinned at 20000,
  facade outbox pinned at 1000, both counting drops instead of
  growing. Dropped here is coalescing plus oldest-eviction, not
  loss of the latest value.
- Fast influx: PASS, live. About 5800 msgs/s sustained against
  about 1000 sends/s with the process at 19 percent of one core.

## 3. Performance comparison

No relay-off against relay-on comparison was possible: the product
server never answered, and the browser never ran. The baseline table
stands unrepeated.

Measured this stage, new wiring, full 644-equipment load:

| Metric | Value | How |
|---|---|---|
| Facade init, real YAML | 3.4 s once | wall clock |
| Streams exposed | 10302 | provider stream specs |
| First tick points | 6869 of 10302 | live tick at 2000 ms |
| Sustained generation | about 5800 msgs/s | summary log delta |
| Sustained delivery | 880 to 1120 msgs/s | blackhole request count |
| Relay CPU full rate | 19 percent of one core | three samples |
| Relay RSS | 222 MB | peak RSS, single sample |
| POST p95 | 280 ms | relay summary |
| Transport queue | pinned 20000, counted drops | stats endpoint |
| Facade outbox | pinned 1000, counted drops | stats endpoint |
| Shutdown | clean manifest, no hang | shutdown log line |

Unchanged from the prior session and not re-measured: POST p95 is
relay-side pacing, identical against localhost, so the limiter
reading carries over. Treat the CPU and RSS numbers as single
samples, not a comparison: the old build measured 16 percent and
108 MB under the same load shape, but the two runs were not
interleaved and the difference is not attributed.

BLOCKED: WebRTC FPS, p95 frame time, dropped frames, browser CPU,
Kit CPU and GPU, end-to-end latency to the real ingest, chart cost
on glass, selected-fetch byte size on the wire.

Scale claim: generation at 644 equipment verified live. Delivery,
snapshot, and UI behavior at that scale are verified by unit and
contract tests only, not by a live run. No support claim is made for
any scale beyond what ran here.

## 4. Final checklist

- Relay data reaches ingest: wire-validated with live points, live
  POST proven only against the blackhole. Real ingest BLOCKED.
- Correct USD object updated: NOT APPLICABLE. No USD writes exist
  by structural decision. Snapshots carry the values instead.
- No cross-equipment mixing: PASS, per-stream identity end to end.
- Per-signal intervals honored: PASS, partial-tick counts.
- Browser detail updates on select: code and contract verified,
  live BLOCKED.
- Selected-only charts: code verified, live unmeasured.
- Non-selected charts idle: code verified, live unmeasured.
- No severe frame drop from the relay: UNMEASURED. No browser run.
- Queue stays bounded: PASS, both queues pinned with counters live.
- Clean shutdown on disconnect: PASS for the relay process
  (survived, recovered, clean manifest). Kit side BLOCKED.

## 5. Known limits and remaining work

- The Windows outage blocks every live claim past the relay
  process boundary. The first job on recovery is the poll bracket
  from the baseline plus the selected-fetch size check.
- 644-equipment generation runs, but delivery still caps near
  1000 sends/s against 5800 generated. Rate matching is open.
- The event inbox has no producer. The lane is verified but idle.
- Quality still dies at the snapshot projection. BAD draws as GOOD.
- Pushes for isaac (six local commits) and relay (one local commit)
  are operator decisions and remain unpushed.
