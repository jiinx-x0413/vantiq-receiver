# Performance remediation: relay on, UI stays smooth

Code changed in this stage. Two units, each verified before the next.
Live re-measurement is blocked: the Windows product server stopped
answering mid-stage (TCP connects time out, relay `sent` froze at
480100 with retries rising). The browser FPS check stays BLOCKED.

## 1. Problem as measured

With the relay flowing, the web app slowed down. The baseline doc
measured the shape: 644 machines and about 1.1 MB per machines-data
response against 194 KB and 2 fields per machine without the overlay,
fetched about 4.5 times per second, with the 250 ms loop pushing about
10000 chart points and rebuilding the detail panel and every canvas on
every tick. The relay process itself used 16 percent of one core, so the
process was never the limiter. Server latency showed no measurable
on/off difference.

## 2. Bottleneck addressed

Browser overwork driven by payload size, not by the relay process and
not by server latency. Dead relay values also inflated every snapshot
forever because nothing expired on the read path (condition A of the
baseline showed the full overlay with the relay off).

## 3. Changed files

Unit 1, commit `a497b7b`:
- `web/js/app.js`: fastPoll fetches one machine through `?asset_id=`
  once a selection exists, relearns when the set empties, resets the
  learned id on errors. Detail and charts skip ticks whose snapshot seq
  did not advance. Table poll unchanged.
- `tests/test_web_compat.py`: pins the `?asset_id=` contract through
  the real Router (one machine, seq preserved, unknown id rejected).

Unit 2, commit `b3ea1c3`:
- `exts/vantiq.client/vantiq_kit/kit/tick.py`: `_build_readings` skips
  signals older than the registry TTL using wall time. Staleness is a
  survival property, so wall time is the right clock here.
- `tests/fixtures_relay.py`, `tests/test_ingest.py`: fixture timestamps
  are fresh by default. The old fixed date was incidental determinism,
  not a staleness contract. Explicit old dates remain for stale cases.
- `tests/test_tick_ingest.py`: stale signals stay out of snapshots,
  fresh signals merge next to them.

Unchanged on purpose: relay transport pacing, sender loop, queue
bounds, batching, Kit tick budget and order, snapshot build order,
WebRTC and streaming code. No new queue, semaphore, worker, or
protocol was added.

## 4. Changed settings

None. No config key changed on either side.

## 5. Queue and concurrency strategy

Unchanged. One bounded queue per lane already existed on both sides
with named owners. This stage removed work (fewer fetches, fewer
redraws, fewer stale signals) instead of adding capacity.

## 6. Before and after

Before, from code and measured bodies:
- Fast loop pulled 644 machines and about 1.1 MB every 250 ms.
- Detail grid and per-key canvases rebuilt every tick.
- Stopped relays kept all values in every snapshot indefinitely.

After, from code and tests:
- Fast loop pulls one machine (about 1.7 KB by division of the
  measured full body) once selected, full body only until then.
- Detail work runs only when the snapshot seq advances.
- Signals older than 60 s leave the snapshot. Proven by unit tests
  with explicit old and fresh timestamps, not by live observation.

Not claimed: browser FPS gain, frame-time delta, server latency delta.
The live bracket needs the product server back.

## 7. Remaining problems

- Live re-measure is blocked on the Windows product server outage that
  started mid-stage. Re-run the section 3 poll script and compare
  against the baseline table once health answers again.
- Browser FPS, long tasks, and WebRTC stats still need the Windows
  runbook from the baseline doc.
- Quality still has no snapshot field, so BAD draws like GOOD.
- Seven relay transport keys still parse without effect.
- No load-time equipment index yet; the registry sync still does the
  gating per tick.
- Generation still outruns delivery about 6 to 1. Dropping is
  coalescing by design, but the gap itself is untouched.

## 8. Regression results

- `pytest tests/ --ignore=tests/test_local_web.py`: 112 passed.
  The ignore is pre-existing breakage, untouched.
- `node --check web/js/app.js`: clean.
- `node tests/charts_series_check.js`: cap and guard behavior unchanged.
- New tests: asset-id filter contract, stale skip, fresh-plus-stale mix.
- Fixture freshness change kept every existing merge test green; the
  one failure it exposed (`test_tick_uses_ctx_registry_not_hub_bindings`)
  was an incidental old timestamp, fixed at the fixture, intent intact.
