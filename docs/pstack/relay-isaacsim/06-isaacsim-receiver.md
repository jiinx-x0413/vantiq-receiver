# Isaac Sim receiver: telemetry sync and equipment registry

Implemented and verified locally. Two commits, full suite green.
No Kit run happened here, so the two extension touch points still
need the Windows smoke run.

## 1. What was built

Unit 1, commit `6bdeb04`. Reload rebuild plus tight ingest ids.
Unit 2, commit `51f4c84`. Bounded event inbox drained in order by
the tick.

Not built, on purpose. No WebSocket layer: no WebSocket exists on
either side and the contract forbids a new transport. The receiver
is the existing HTTP ingest path plus the new inbox. No EquipmentIndex
module either: the MachineRegistry already is the O(1) index, and a
second map would split ownership. No USD writes from relay data: the
contract keeps values in the Python store and snapshots, and the merge
path has no scene handle by construction.

The task example `{"signals": {"temperature": ...}}` shape is not
implemented. The contract wire shape wins: one normalized message per
signal with equipment id, schema id, timestamp, sequence, signal name,
value, unit, and quality. The example was illustrative; the contract
is normative.

## 2. Files and classes

- `core/vantiq_core/scene/prim_registry.py`: `rebuild_product_registry`
  builds a fresh registry from the current bindings, diffs old ids
  against new ones, and reports kept, added, removed, registered,
  skipped, and duplicate entries. Never mutates the old registry.
- `core/vantiq_core/comms/product/ingest.py`: the ingest boundary
  accepts only `^[A-Z][A-Z0-9_]*_\d{3}$` equipment ids. Signal names
  and scene-side registry keys keep their loose rules.
- `exts/vantiq.client/vantiq_kit/extension.py`: `_cmd_start` and
  `_recover_scene` rebuild instead of additive-syncing, swap the fresh
  registry into the context, and log kept, added, removed, and skipped
  counts. Failures keep the previous registry and log instead of
  breaking scene open.
- `core/vantiq_core/comms/product/events.py`: `RELAY` source,
  `EventInbox` (bounded FIFO, drop-new with count, dedup by event id,
  per-stream stale watermark, malformed counted never thrown), and
  `ui_event_from_inbox` (pure projection to `UiEvent`).
- `core/vantiq_core/comms/product/types.py` and `api.py`:
  `event_inbox` field on both contexts with the same ownership words
  as ingest.
- `exts/vantiq.client/vantiq_kit/kit/tick.py`: `_drain_inbox` applies
  drained items to the EventLog in arrival order within a 100-per-tick
  budget, remainder carries over. Runs before snapshot publish so one
  tick shows one consistent state.

## 3. Real data flow

HTTP thread: `Router` validates the envelope and puts messages in the
`IngestStore`. Tick, main thread only: drain up to 500 ingest points,
merge into the runtime registry with the known-ids gate, drain up to
100 inbox events into the EventLog in arrival order, build the
snapshot from USD readings plus the runtime overlay, publish it.
Inbox producers append directly today; no wire route feeds the inbox,
so the lane idles at zero cost until a producer exists.

## 4. Threading

Network threads enqueue and read locked stores only. No Kit or USD
call happens off the main thread: the merge, the registry swap read
path, and the snapshot build run on the Kit tick, and `_do_apply`
selection writes stay behind `post_next_frame`. No per-message tasks
are created anywhere on this path; the only background tasks remain
the single pump and the product server threads.

## 5. USD data sync, decided

Relay values stay in the Python store and snapshots. They never write
USD prims. Scene stamps stay the identity source and the yaml stays
the build override. The merge path cannot reach a prim because it
holds no scene handle, so this is structural, not a comment asking
future code to behave.

## 6. UI delivery

Selected-only fetching and charts landed in the remediation stage and
are untouched here. Inbox events land in the EventLog, readable
through the existing current-events endpoint and filterable by the
new `RELAY` source. The browser events panel was deleted earlier, so
no UI renders them yet; that is a separate UI decision, not taken here.

## 7. Errors

Malformed envelope or message: 400, nothing stored. Unknown
equipment: counted `skipped_unknown`, no state created. Duplicate
equipment id at load: keep-first, reported, never merged. Tight-id
violation at ingest: 400 with the offending index. Stale or duplicate
inbox items: counted, never queued. Full inbox: `full` to the caller
with a drop count, nothing evicted. Scene reload: fresh build plus
diff report, fallback keeps the previous registry. Every failure mode
leaves the Kit app running.

## 8. Tests

Full suite: 125 passed, pre-existing `test_local_web` ignore
untouched. New: 6 rebuild and boundary tests, 7 inbox tests. Changed:
13 ingest and tick tests moved to contracted ids with intent kept
(one case test now asserts boundary rejection plus a registry-level
exact-match check). The rebuild helper is fully Kit-free tested; the
extension swap lines need the Windows smoke run because Kit modules
do not import here.

## 9. Remaining issues

- The two extension swap sites run only on Windows. Smoke test: open
  the scene, remove one equipment from the bindings source, reload,
  and confirm the log line shows removed 1 and the machine leaves
  machines-data.
- No inbox producer exists yet, so the lane is verified but idle.
  Wiring relay fault events to it is future work with its own kind
  vocabulary decision.
- Rate matching is untouched: generation still outruns delivery about
  6 to 1, and the queue stays pinned full by design.
- Quality dies at the snapshot field and non-numeric signals do not
  chart. Both predate this stage and stay open.
