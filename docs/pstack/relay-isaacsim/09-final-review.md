# Final review: relay to Isaac Sim integration

Two adversarial reviewers examined the full diffs. I verified the
load-bearing facts by reading code and running the suites, fixed what
was safe to fix, and recorded the rest below with verdicts. No commit
and no push happened in this stage.

## Verdicts

Architecture: ISSUES, all addressed or recorded. Concurrency:
PASS with one documented reservation. Data integrity: PASS.
Performance: BLOCKED on live comparison, no improvement claimed.
Regression: PASS, both suites green plus the node harness.
Cleanup: PASS, no behavior change.

## 1. Architecture review

The data-generation package mirrors the existing telemetry path
instead of forking it. Provider, scheduler, stepper, and transport
are reused untouched. The facade owns validated config plus a bounded
outbox, and composition drives it through the same pump loop as
before. No second generation path exists.

Fixed in this stage:
- Strategy set had two sources. The validator now derives from
  `registry.known_kinds`, single source, tested.
- The `enabled: false` flag parsed but did nothing. Translation now
  filters disabled equipment, tested.
- Facade carried a dead `seed` field, an unused import, and a
  docstring contradicting its own introspection properties.
  Removed, removed, corrected.
- The validator rejected unhashable types with a raw TypeError.
  Guarded, with an accurate message.

Kept as designed, against reviewer suggestion:
- No shared DTO package and no second scheduler. Both would
  duplicate pinned code for no caller.
- No EquipmentIndex module. The MachineRegistry is the O(1) index.
  A second map would split ownership.
- No WebSocket layer. The HTTP ingest path is the receiver.

Recorded, not changed:
- `produced_total` now counts generated points even when a later
  publish fails. The old code counted zero for a failed tick. The new
  meaning is defensible and the pump still continues on error, but
  it is a semantic change worth knowing when reading the summary.
- `SCHEMA_PATH` stays required although nothing reads it anymore.
  It anchors the documented source of the YAML. Dropping it is a
  one-line change deliberately left for the connection step.
- The facade outbox and last-point map have no production reader
  yet. They serve `generate_batch` and `get_equipment_state`, which
  exist as API surface for diagnostics and future routers.

## 2. Concurrency review

One pump loop per process, unchanged. At most one scheduler task,
unchanged. Bounded outbox with counted drops, no new queue. HTTP
threads only enqueue and read locked stores. The tick owns all
mutation. No Kit call off the main thread. No per-message tasks.

Reservation: the facade exposes `start`, and composition deliberately
never calls it. A second driver would double-pump and bypass pause.
The single-driver rule is now written on the method. No code change
beyond the docstring, since removing `start` would break the tested
lifecycle and standalone harnesses.

## 3. Data integrity review

Tight ingest ids reject loose senders with 400 and nothing stored.
Registry keys stay raw and loose for the scene side. Duplicates keep
first and report. Unknown ids are counted, never created. Stale
messages drop by watermark on all three stores. The seq reset on
server restart rebases the client guards instead of freezing charts.
Downsampled pairs keep original order. The stale statusline measures
snapshot freshness, not per-signal freshness, because the snapshot
carries no per-signal timestamps yet.

The event lane never coalesces and never silently drops: full
returns `FULL` with a count, duplicates and stale redeliveries are
counted, the tick applies in arrival order within budget, and the
EventLog dedups by event id for idempotent redelivery.

## 4. Performance review

No improvement is claimed. The live comparison is BLOCKED because the
product server never answered during this program, and no browser
exists on this side. Numbers below are single samples with their
limiter stated, not comparisons.

- Facade init on the real 2.3 MB YAML: 3.4 s once, 10302 streams.
- First tick at 2000 ms: 6869 points in 34 ms.
- Sustained generation about 5800 msgs/s against delivery about
  1000 msgs/s. Queue pinned full with counted drops on both lanes.
- Relay process about 16 to 19 percent of one core, 108 to 222 MB
  RSS across runs. The spread is not attributed; the two samples
  differ in uptime, outbox fill, and measurement method.
- POST p95 near 280 ms identical against a localhost blackhole, so
  the limiter is relay-side pacing, not the link. Measured, not
  inferred.

## 5. Regression review

Two reviewers, one per repo, adversarial with no praise allowed.
Their findings above are the acted-on set. Dismissed after reading
the code:

- Wall-clock staleness as critical: rejected. Event time is wall
  epoch on both sides of the comparison, and a paused sim runs no
  ticks, so nothing is marked while paused. Resume with a live
  relay refreshes values at once. Only a stopped relay plus an old
  snapshot reads stale, which is correct.
- Registry split-brain on reload: rejected. Both the product
  registry and the hub rebuild from the same new bindings in the
  same path, in that order, verified by reading both call sites.
- Inbox with no producer as dead code: kept deliberately. The lane
  is wired, drained, and tested. The producer is future work.
- Unifying the three watermark comparisons: declined. String
  fast-path at the boundary versus parsed instants inside is
  intentional, and merging them buys nothing observable.

Kept as known limitations, all documented where they live:
EventLog eviction bounds the end-to-end no-loss claim, the tight
regex has no migration counter, and the extension swap paths never
ran here.

## 6. Cleanup review

Removed without behavior change: an unused import in tick, dead
test scaffolding, the facade dead field and import, the phantom
tolerance parameter and its dead branch, a stale docstring. Verified
by the unchanged green suites, not by reading the diff alone.

## 7. Changed files

Relay, one local commit on top of the service commit: validator,
loader, facade, plus tests. Isaac, uncommitted working tree: charts,
app, tick, events, types, api, ingest, prim_registry, extension,
plus tests and the node harness. Full file lists are in sections 2
and 6 of the per-stage docs.

Test results: relay 99 passed, isaac 128 passed, node harness all
five checks true, pre-existing `test_local_web` ignore untouched.
The tight-id fallout touched 13 test files with intent preserved.

## 8. Known issues

- `generation.yaml` is untracked. A fresh clone fails fast at
  startup until it is committed. The file is required, so this is
  the first thing to resolve before any fresh deploy.
- `.env` is local-only and carries the Windows gateway URL plus the
  shared ingest token. Fresh environments need both values.
- The product server outage from the remediation stage is
  unresolved. Every live verdict past the relay process is BLOCKED.
- Six isaac commits and two relay commits wait for operator sign-off.
- Quality still dies at the snapshot projection. Non-numeric
  signals still do not chart. Rate matching is untouched.

## 9. Future work, ordered

1. Commit `generation.yaml` and push the verified stacks.
2. Restore the Windows side, rerun the baseline poll bracket, and
   compare selected-fetch bytes against the 1.1 MB full body.
3. Run the Windows runbook profiles and the scene-reload smoke test.
4. Decide the YAML-as-authoring-source question from the config doc.
5. Rate-match generation to measured delivery, then revisit the dead
   transport knobs.
6. Carry quality to the snapshot field and chart non-numeric signals.
