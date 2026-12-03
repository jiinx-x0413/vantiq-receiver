# Integration contract: relay to Isaac Sim

Design only. No code changed. Synthesized from two arena candidates plus a cross-judge, grounded on `00-repository-map.md` and `01-performance-baseline.md`.

## Synthesis note

Base: candidate A (registry-centric, wire-is-contract). The cross-judge scored A above B on all six rubric criteria, with the gap widest on minimal diff and queue ownership. My own read agrees: A preserves the test-pinned stores and closes the confirmed defects with named file edits, while B replaces pinned stores before Windows timing exists.

Grafts from B into A:
- Per-pixel min/max downsampling plus step tracks for string and bool signals, into the chart buffer design.
- Demand and cursor-ack thinking reserved as the rate-matching follow-up to baseline item 6.4. A ships drop counters first, then cuts generation to fit measured delivery. B's sampling hint can ride that later change.

Rejected: shared canonical DTO package plus transport-agnostic event bus (leakage, temporal stages, dead transport abstraction, runtime mismatch with the stdlib-only core). Rejected: demand manifest in the ingest response plus store replacement (unmeasured encoding cost, migration risk, new digest route, overwrite-oldest ring can drop must-not-lose events).

Convergence: both candidates agreed on the load-time ID index, the stale watermark rule, the thread boundary, selected-only charts, and the quality-at-projection fix. No dropouts.

Verification of the design inputs: quality is validated at ingest (`ingest.py:75-77`), stored per signal (`runtime_registry.py:31-39,289-300`), and lost only because `Field` has no quality member (`snapshot.py:68-90`) and the build never reads it. The wire needs no change. The 6:1 generation-to-delivery gap, the 280 ms relay-side pacing, and the 1.1 MB payload are measured in the baseline doc.

## 1. Final architecture

Two deep owners, one per process. The HTTP envelope is the only shared shape. Normalization happens once at the Isaac boundary.

- Relay: `TelemetryExport` owns both queues and routes by point kind.
- Isaac: `RuntimeIngest` owns enqueue on HTTP threads and merge on the Kit tick.
- Browser: `DetailView` owns selection, subscription, buffers, and charts state.

## 2. Data flow

```mermaid
flowchart LR
  subgraph RELAY["relay"]
    GEN[Scheduler<br/>tick 50 ms] --> EXP[TelemetryExport<br/>publish routes by kind]
    EXP --> LQ[latest_state_store<br/>bounded, coalesce]
    EXP --> EQ[event_outbox<br/>FIFO, backpressure]
    LQ --> BAT[batcher<br/>coalesced latest + whole events]
    EQ --> BAT
    BAT --> POST[IngestClient POST<br/>same envelope]
  end
  subgraph ISAAC["isaac"]
    POST --> ING[POST /api/ingest<br/>RuntimeIngest.enqueue]
    ING --> IS[IngestStore<br/>latest + dedup]
    ING --> EI[EventInbox<br/>FIFO + dedup]
    IS --> TICK[Kit tick<br/>drain_and_merge, budget 500]
    EI --> TICK
    TICK --> RT[EquipmentRuntimeRegistry<br/>last-good + quality + state]
    RT --> SNAP[snapshot_view<br/>extra to physics + quality]
    SNAP --> API[GET machines-data<br/>page + selected-only]
  end
  API --> UI[DetailView<br/>selected machine only]
  USD[USD scene readings] --> SNAP
```

No new transport, no server, no WebSocket. Batch shape stays `{schema_version, batch_id, sent_at, messages[1..500]}`. Events travel in the same envelope with a kind flag and route to the FIFO inbox.

## 3. Module duties

### Relay (no new dependencies)

| Module | Duty |
|---|---|
| `telemetry_export.py` (new) | `TelemetryExport`: sole writer of both relay queues, routes by point kind, exposes publish, drain, stats |
| `message_queue.py` (keep) | `StreamStore` mechanics for the latest lane |
| `event_outbox.py` (new) | Bounded FIFO, full returns FULL, dedup ids, never evicts silently |
| `batcher.py` (edit) | Point to wire plus event append-whole, no semantic change |
| `http_client.py` (keep) | Existing decision table |
| `dispatcher.py` (keep) | Semaphore plus token bucket |
| `transport_service.py` (edit) | Sender loop drains `TelemetryExport` across both lanes |
| `composition.py` (edit) | Wires `TelemetryExport` as the single publish entry |
| `configs/transport.json` (edit) | Wire or delete the seven dead keys in the same change, never alone |

### Isaac (core stays Kit-free and stdlib-only)

| Module | Duty |
|---|---|
| `comms/product/ingest.py` (edit) | Tighten ID regex, pass quality through, route events, keep envelope shape |
| `comms/product/runtime_ingest.py` (new) | `RuntimeIngest`: enqueue plus drain_and_merge, sole queue owner |
| `scene/equipment_index.py` (new) | `EquipmentIndex`: build-once ID to prim map, keep-first |
| `telemetry/runtime_registry.py` (keep plus minimal edit) | Merge semantics plus quality and state on the stored signal |
| `comms/product/snapshot.py` (edit) | Quality and state passthrough, TTL skip on read, paged plus selected-only responses |
| `kit/tick.py` (edit) | Calls drain_and_merge, keeps order, budget inside |
| `web/js/detail.js` (new) | `DetailView`: select, push, hide, buffers, seq guard |
| `web/js/app.js` (edit) | Poll split into table page and selected-only charts, delegates to DetailView |
| `web/js/charts.js` (keep plus BAD rendering) | Canvas primitives plus distinct BAD segments |

## 4. Data contract

Each message carries equipment_id, schema id, timestamp, sequence, signal name, value, unit, and quality or state. Origin schema fields travel verbatim and are never remapped.

Conversion ownership: relay `batcher` converts internal points to wire dicts with no semantic change. Isaac `validate_ingest_envelope` converts wire dicts to normalized readings: parses the timestamp once, enforces the ID rule, defaults quality to GOOD only when the key is absent. No other module parses wire. No shared cross-repo DTO package exists by design.

Quality is first-class end to end: wire quality to registry signal quality to snapshot physics field `{value, unit, source, warn, crit, quality, state}` to UI badge. BAD renders distinctly and never draws like GOOD. String and bool signals keep their type; charts render numerics and the grid renders all kinds with a text-only hint.

## 5. Queue policy

| Lane | Relay owner | Isaac owner | Policy | Bounds |
|---|---|---|---|---|
| Latest-state telemetry | `TelemetryExport` | `RuntimeIngest` | Per-stream coalesce, latest wins, oldest evicted on overflow, coalesced and evicted drops counted separately | Relay 20000 kept, Isaac 10000 kept, depth plus counters reported |
| Events and commands | `TelemetryExport` | `RuntimeIngest` | Strict FIFO, never coalesced, full returns FULL with backoff, bounded shutdown drain with manifest | Small bounded FIFO around 2000, overflow blocks the producer |

Telemetry stays at-most-once latest-wins. Events stay at-least-once with idempotent apply by event id. Telemetry never borrows event budget and events never borrow telemetry budget.

## 6. Equipment ID mapping

- ID rule `^[A-Z][A-Z0-9_]*_\d{3}$`, enforced at both boundaries. Publish rejects malformed IDs before enqueue. Ingress rejects them with counted details before storage. The looser in-code regex tightens to this rule in the same change.
- USD stamps stay the scene source of truth, yaml stays the build override. Neither is consulted per message.
- `EquipmentIndex.build` runs once per scene load at the existing registry sync hook. Keep-first on duplicates with a counted report. Unknown IDs never create entries.
- The `known_ids` gate stays closed at merge. Unknown senders count as `skipped_unknown` with the ID retained for diagnosis. The old `None` disables gate path is deleted.
- Stale rule per stream on the numeric `(event_time, sequence)` mark: newer time wins even on seq reset, older time loses even with higher seq, equal-or-lower mark drops. Documented once on the normalized type, referenced at both call sites.

## 7. Threading policy

HTTP threads run enqueue only: auth, validate, put, prompt 202. They never touch the registry, USD, or snapshots. The Kit tick runs `drain_and_merge` only: drain within budget, apply with `known_ids`, collect the outcome report. No Kit API off the main thread. The merge loop allocates nothing per message beyond the validated struct. Relay values never receive a scene handle, so no future edit can write prims from this path by accident.

## 8. UI subscription policy

One subscription at a time, owned by `DetailView`. Select order is fixed: unsubscribe old, discard old buffers, subscribe new, resync from the latest snapshot, first render. The seq guard resets on select, so a late old-machine snapshot cannot render. Hide removes the subscription and freezes buffers. History buffers are per-signal rings keyed by machine and signal. Full buffers decimate by min/max-preserving stride, drawn at most one point per pixel column.

Fetch split: the 2 s loop carries a page of 50 summaries, the 250 ms loop carries only the selected machine's full fields. Unselected history goes dark by design.

## 9. Error handling

- Malformed envelope or message: structured 4xx with per-message detail, nothing stored.
- Unknown equipment: counted `skipped_unknown`, ID retained, no state created.
- Stale or duplicate: counted, dropped silently from state, visible in the merge report.
- Full event FIFO: `FULL` to the producer with backoff, never silent eviction.
- POST failures: existing decision table (2xx send, 413 split, 429 retry, 5xx retry, other 4xx drop), Retry-After capped at 5 s.
- Shutdown: bounded drain of both lanes with a manifest satisfying drained plus dropped equals generated.

## 10. Performance protection

- Relay delivery stays latest-wins with the two drop counters separated, so tuning sees coalescing versus eviction.
- Snapshot responses stay paged and selected-only; the full 644-machine 1.1 MB shape never returns to the browser.
- Chart work per tick stays proportional to the selected machine only, skipped entirely when seq is unchanged.
- Read-path TTL skip keeps stopped relays from inflating snapshots and looking live.
- Generation stays matched to measured delivery after the counters ship; the 6:1 gap is handled by cutting generation, not by raising limits into an unpaced link.

## 11. Build order

1. Restart the relay with the fixed ingest URL and confirm `sent` rises. Nothing else matters until delivery flows.
2. `EquipmentIndex` plus the tightened ID regex at both boundaries with counters.
3. `RuntimeIngest` behind the existing tick call order, budget inside.
4. Quality and state on the snapshot field plus BAD rendering plus the non-numeric hint.
5. `TelemetryExport` lane split with per-lane counters.
6. `DetailView` selected-only rendering plus the poll split plus TTL skip.
7. Wire or delete the seven dead transport keys with their README corrections in the same wave.

Verify each step against the bar in section 12 before starting the next.

## 12. Test strategy

Pin behavior, not implementation. Extend the existing suites: contract tests for the tightened ID rule and quality passthrough, merge tests for the closed gate and TTL skip, transport tests for per-lane counters and FULL backpressure, web-compat tests for the paged and selected-only response shapes plus old-client tolerance of the new quality member. Keep the node harness for the chart ring buffer and add the downsample and seq-guard cases there. No browser rendering tests; the scope stays excluded as today.

## 13. Bar

Machines-data p50 at the no-overlay baseline for equal machine count, zero long tasks over 50 ms per chart tick on the operator browser, `dropped_evicted` growth near zero at steady state after rate matching, and every reported number shipped with run count, spread, and limiter.
