# Performance baseline: relay slows the WebRTC web app

No code changed. All harness files live in `/tmp/opencode/perf`, outside both repos.

## 1. Experiment environment

- Relay host: WSL2, 32 cores, load 0.06 at start. Relay runs here on port 8001.
- Product server: Kit on Windows, port 3000, reached from WSL through the gateway `172.21.16.1`.
- Relay `.env` points at the gateway URL (fixed earlier, operator-visible change, gitignored).
- Browser and Kit stay on Windows. Nothing on that side was touched.
- Claim tested: relay on makes the web app slow, relay off returns it to normal.

## 2. Conditions

| ID | State | How |
|---|---|---|
| A | Relay process off, Kit streaming | Relay never started; runtime registry in Kit still holds earlier relay values |
| B | Relay on, generation paused | `POST /api/transport/pause`; transport keeps draining |
| C | Relay generating, receiver no-op | Temp `.env` to a local stdlib blackhole returning 202, relay restarted, restored after |
| D | Relay generating, real ingest | Production `.env`, relay restarted |
| A2 | Relay off again | Relay stopped after D, re-measured for drift |

Each machines-data cell is 7 sequential polls, 1 s apart. Order was A, B, C, D, A2, so A2 brackets drift.

## 3. Measured results

### 3.1 machines-data latency and size (WSL poll, milliseconds, bytes)

| Cond | p50 | min | max | bytes | Note |
|---|---|---|---|---|---|
| A | 196 | 67 | 294 | 1126628 | relay off, overlay still in snapshots |
| B | 68 | 26 | 143 | 1126388 | paused, queue drained to 0 |
| C | 206 | 66 | 302 | 1126388 | blackhole, Isaac gets nothing new |
| D | 252 | 77 | 1130 | 1126330 | full path, one 1130 ms spike |
| A2 | 302 | 83 | 1403 | 1126410 | relay off, three spikes over 1.2 s |

Runs: 7 per condition, sequential, not interleaved across conditions. Medians differ less than run-to-run spread. A2 spikes happened with the relay off. Verdict on server latency: no measurable difference between relay on and off from this data. The limiter of this comparison is variance, not the relay.

### 3.2 Relay process (single instance, verified by PID)

| Cond | CPU (% of one core) | RSS | Generated/s | Sent/s |
|---|---|---|---|---|
| B paused | 4 | 108 MB | 0 | drains queue |
| C full rate, blackhole | 14 | 108 MB | 5800 | 990 |
| D full rate, real ingest | 16 | 108 MB | 5800 | 880-910 |

Generation outruns delivery by about 6 to 1 even against a localhost blackhole. Queue pins at 20000. About 80 percent of generated points never send. Dropped here means superseded coalescing plus oldest-eviction, confirmed in `message_queue.py:50-107`, not only failures (`failed=0`, `retried=0` throughout).

### 3.3 Relay POST latency

p95 per-attempt latency sat at 282 to 290 ms in B, C, and D alike. The blackhole leg is localhost, so the 280 ms is relay-side pacing, not the network. Sustained delivery caps near 1000 messages per second against generation near 5800 per second.

### 3.4 Payload shape (measured from a saved 1126365 byte body)

- 644 machines, 14 to 18 physics fields each (matches the schema rule of 14 plus index mod 5).
- Business keys per machine: `fault_active`, `status`.
- Python `json.loads` on the body: 6 to 8 ms, 7 runs. Proxy only, not the browser parser.
- Without the overlay the panel showed 2 fields per machine and about 194 KB (screenshot evidence from the slow session). Overlay multiplies the payload about 6 times.

### 3.5 Browser work per 250 ms chart tick (static count, not timed)

`chartUpdate` pushes one point per numeric field per machine per tick: about 644 times 16, roughly 10000 pushes, then rebuilds the detail grid and redraws one canvas per key. `renderMachines` rebuilds up to 50 table rows per 2 s poll. No browser timing was possible from WSL, so these are loop counts from the code, not costs.

## 4. Bottleneck classification

1. Relay CPU and generation: ruled out. 16 percent of one core at full rate.
2. Relay queue and worker overload: present but self-inflicted. The queue stays full and drops 80 percent by design (latest wins). Freshness survives, history does not.
3. Transport and network: bounded at about 1000 sends per second by relay-side pacing. Not the web slowdown, but the reason most points never arrive.
4. Isaac WebSocket receive: not applicable. No WebSocket exists. HTTP ingest returns 202 promptly (probe evidence).
5. Kit main thread block: BLOCKED. Needs tick timing on Windows.
6. USD attribute updates: BLOCKED. Needs Kit-side timing.
7. Browser JS and rendering: prime suspect, unmeasured. Payload times 6, full re-render every 250 ms, at 4.5 fetches per second. Consistent with the report, not yet timed.
8. Chart rendering: suspect, unmeasured. Same evidence as 7.
9. WebRTC streaming itself: BLOCKED. Needs `getStats` on Windows. The video path is independent of the poll loops in the code, but independence in code is not proof of independence on the machine.

Several causes can coexist. Current evidence clears 1 and 4, implicates 2 and 3 for data loss, and points at 7 and 8 for the visible slowdown without timing proof.

## 5. WebRTC FPS versus web UI FPS

These are separate paths in the code. Video renders through the `OVWebRTC` streamer gated on boot state. UI numbers render through the 2 s poll loop and the 250 ms chart loop. They share only the browser process and the machine.

Neither FPS was measured. The separation method: with the stream running, record `RTCPeerConnection.getStats` (frames per second, drops, freezes, jitter) while separately recording `requestAnimationFrame` gaps and long tasks with the chart loop on versus paused. If video FPS holds while UI janks, the UI loops own it. If both fall together, suspect machine contention (Kit plus browser plus stream on one box). That run needs Windows and stays BLOCKED.

## 6. Improvement directions

No code changes made. Each item names the cause, the evidence, the file, the problem, a direction, a side effect, and how to verify.

### 6.1 Cap the machines-data payload

- Cause: 1.1 MB per response at 4.5 fetches per second.
- Evidence: sections 3.1 and 3.4.
- File: `core/vantiq_core/comms/product/snapshot.py:360` and `web/js/app.js` poll loops.
- Problem: every poll ships all 644 machines with full history-grade fields.
- Direction: page or filter by viewport selection, or split the 250 ms chart fetch (one machine) from the 2 s table fetch (page of 50).
- Side effect: chart history for unselected machines stops updating.
- Verify: repeat section 3.1 and compare medians plus browser long-task counts.

### 6.2 Stop re-rendering everything every 250 ms

- Cause: full detail rebuild and per-key canvas redraw per chart tick.
- Evidence: section 3.5 loop counts.
- File: `web/js/app.js:331` (`chartUpdate`) and `web/js/charts.js`.
- Problem: DOM rebuild cost scales with field count, which the overlay multiplied.
- Direction: update text nodes in place, redraw only the selected machine, skip ticks with no new seq.
- Side effect: more stateful UI code to keep correct.
- Verify: long-task count before and after on the same snapshot payload.

### 6.3 Expire stale relay values

- Cause: runtime registry never expires on read, so stopped relays still inflate every snapshot.
- Evidence: condition A carried the full overlay with the relay off.
- File: `exts/vantiq.client/vantiq_kit/kit/tick.py:35` (`_build_readings`).
- Problem: payload stays large and the screen shows dead values as live.
- Direction: skip signals older than the TTL on the read path, mark stale machines in the UI.
- Side effect: flapping when data is borderline late.
- Verify: stop the relay, watch payload shrink to the 2-field shape within TTL.

### 6.4 Match generation to sustainable delivery

- Cause: 5800 generated per second against about 1000 sent per second.
- Evidence: section 3.2 and 3.3.
- File: `configs/transport.json`, `app/composition.py:166`, `app/services/transport/transport_service.py`.
- Problem: the queue is permanently full, so tuning knobs cannot be observed and drops hide real loss.
- Direction: lower per-signal rates or stream count to fit measured delivery, then re-tune batching. Do not just raise the rate limit (forbidden by the task, and the limiter is pacing, not the cap).
- Side effect: lower time resolution per signal.
- Verify: queue depth stays under max and `dropped` growth approaches zero at steady state.

### 6.5 Wire or delete the dead transport knobs

- Cause: seven config keys parse but never affect the pipeline (map section 8.1).
- Evidence: explorer trace plus this run (summary interval ignored, retry constants hardcoded).
- File: `app/composition.py:166`, `app/core/config.py`, `configs/transport.json`.
- Problem: the next tuning session will turn knobs that do nothing.
- Direction: wire them or delete them from config and README in one wave.
- Side effect: config shape change for operators.
- Verify: change each knob, observe the matching counter move.

## 7. Improvement priority

1. Items 6.1 and 6.2 first. They match the symptom with the least work and the clearest before and after.
2. Item 6.3 next. It fixes correctness (dead values look live) and shrinks the payload for free when the relay stops.
3. Item 6.4 next. It makes the relay honest about what it can deliver.
4. Item 6.5 with any transport touch. Never alone.
5. Windows-side runs (Kit tick, browser profile, `getStats`) before any Kit or streamer change.

## 8. Files to change later, files to keep

Change later: `snapshot.py` response shape, `app.js` poll and render loops, `tick.py` read path, `transport.json` plus composition wiring, both READMEs.

Keep: telemetry generation, runtime registry merge semantics, ingest validation, transport decision table. Tests pin all four.

## 9. Goal and bar

Goal: relay on, web app as responsive as relay off, with live values on screen.

Bar: same machines-data p50 as the no-overlay baseline at equal machine count, zero long tasks over 50 ms per chart tick on the operator browser, relay `dropped` growth near zero at steady state, and every number in a future report ships with run count, spread, and limiter per the benchmark checklist.

## 10. BLOCKED with runbook

Blocked items need Windows and were not estimated:

- Kit tick average and p95, Python callback time, USD update time, main-thread block time.
- Browser `requestAnimationFrame` gaps, long tasks, JS CPU, chart cost split.
- WebRTC `getStats`: FPS, drops, freezes, loss, jitter, bitrate, split by stream versus UI.

Runbook for the operator: open the console on `localhost:3000`, relay off, record 60 s of `getStats` plus a performance profile. Start the relay, wait 60 s, record again. Save both profiles and the two `machines-data` sizes. Send the files back and the comparison can proceed without guessing.
