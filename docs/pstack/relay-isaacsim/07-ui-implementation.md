# UI implementation: equipment detail realtime sync

Implemented and verified locally. Two commits on top of the
remediation stack. No browser run happened here, so DOM behavior is
reviewed, not executed. Everything executable is pinned by tests.

## 1. What was built

Unit A, in `bac3362`: min/max chart decimation. `Charts.downsampleMinMax`
reduces any value list to about two points per pixel column while
keeping spikes, drops non-finite values before they reach a canvas
path, and returns small inputs unchanged. `renderSignal` draws the
decimated polyline; scale still comes from the full series so the
axis does not jump when zooming in effect.

Unit B, in `71ef519`: frozen-feed stale state. `Charts.isStaleData`
is a pure decision: advancing seq is fresh, frozen past the timeout is
stale, unknown seq never reports stale. The poll loop tracks the last
advancing seq and its wall time, and the machines statusline shows
`stale (Ns)` in warn color when the feed freezes. Detail text is
untouched; the dot carries the state.

## 2. State flow

Click a row: `selectedId` updates, detail renders synchronously, and
the next fast poll fetches only that machine via `?asset_id=`. Change
selection: `selectedId` switches, the learned chart id follows it, the
detail seq guard resets through new data, so the old machine's chart
cannot linger. Both loops note every snapshot seq; staleness is a
function of that note, not of the DOM.

No new subscription objects exist. The poll loops are the
subscription, and narrowing the fetch URL plus the seq guard is the
unsubscribe. The detail panel has no close affordance, so there is
nothing to clean up on hide.

## 3. Chart update policy

Fast loop every 250 ms fetches one machine. Series push for every
numeric field, skipped when the seq repeats. Detail rebuild and canvas
redraw run only on new seq. History is a 60-point ring per series.
Rendering draws at most about two points per pixel column after
decimation. Non-numeric signals stay text-only in the detail grid;
they never enter a series, unchanged from before.

## 4. Frame budget accounting

Per 250 ms tick, worst case now: one fetch of one machine, pushes for
about 16 fields, one detail rebuild, about 16 decimated canvas
draws. Before: one 1.1 MB fetch of 644 machines, about 10000 pushes,
one full detail rebuild, full-canvas draws. The table loop still
rebuilds up to 50 rows every 2 s. Counts come from the code, not from
a browser profile, which stays BLOCKED on Windows.

## 5. UI states

Loading is the boot overlay. Connected is the api dot plus a clean
poll. Updating is implicit in every successful poll and not labeled
separately. Stale is the new frozen-feed state on the machines
statusline. Disconnected is the api offline state with the persisted
error line. Invalid data is the 400 and error states on machines,
selection, and the product error line. Unknown seq never reports
stale, so empty snapshots do not flicker the indicator.

No WebSocket exists on either side, so there is no socket state to
show and no reconnect logic to add. The Reconnect button belongs to
the video stream and is untouched. Selection POST debounce and the
150 ms coalescing are unchanged.

## 6. Tests

Full suite: 127 passed, pre-existing `test_local_web` ignore
untouched. The node harness runs the real `charts.js` and now pins
cap eviction, duplicate accumulation, decimation bounds with spike
survival, and the stale decision table. Two pytest tests assert the
new harness keys. Server-side selected fetch was pinned in the
remediation stage. DOM rendering stays out of scope and is not faked.

## 7. Remaining

The operators decision from the contract still stands: numeric-only
charts with text fallback, documented here instead of fixed. Quality
still has no snapshot field, so BAD draws like GOOD. The selected
fetch assumes the server answers; the learned chart id resets on any
failed poll and relearns on the next success. Browser FPS, long
tasks, and stream-versus-UI separation still need the Windows runs
from the baseline runbook.
