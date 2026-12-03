# Repository map: relay to Isaac Sim

Reference map of the two projects and the data path between them. Every claim points at code. Read-only investigation, no code changed.

Paths used below:

- Relay root: `/home/jinx/projects/vantiq-relayserver/vantiq-relayserver`
- Isaac root: `/mnt/d/nvidia/vantiq-isaacsim`

## 1. Whole structure

### Relay (`vantiq-relayserver`, branch `main`, clean)

FastAPI telemetry generator. It builds synthetic sensor streams from JSON files and POSTs them to the Isaac product server. No Isaac Sim needed. No Kafka, no MQTT. The only egress is HTTP POST through `httpx`.

```
main.py                      FastAPI app, lifespan, router mounts
app/api/routers/           health + telemetry/transport HTTP routes
app/composition.py         composition root: settings, provider, scheduler, transport, pump loop
app/core/                  Settings loader, logging setup
app/services/telemetry/    schema loader, mock provider, scheduler, anomaly engine
app/services/transport/    queue, batcher, HTTP client, dispatcher, transport service
configs/transport.json     numeric tuning (some keys unwired, see 8.1)
data/telemetry/            equipment_schema.json (644 equipment), anomaly_rules.json
tools/check_schema_alignment.py  ID overlap audit across relay, yaml, live API
tests/                     12 files, 76 tests, stdlib mock ingest, no network
```

### Isaac (`vantiq-isaacsim`, branch `main`, clean)

Kit extension plus loopback product plane. The Kit tick owns the scene state and serves it over HTTP on the same origin as the browser UI. Relay data enters through `POST /api/ingest` and merges into snapshots.

```
exts/vantiq.client/vantiq_kit/extension.py   Kit lifecycle, scene open, tick subscription
exts/vantiq.client/vantiq_kit/kit/tick.py    per-tick poll, ingest merge, snapshot publish, run drain
exts/vantiq.client/vantiq_kit/kit/selection.py  browser click to USD selection
core/vantiq_core/comms/product/  product plane: server, router, ingest, snapshot, events, types
core/vantiq_core/scene/          bindings, registry, discovery, equipment metadata
core/vantiq_core/telemetry/      runtime registry (relay signal state)
web/                         browser UI: app.js, charts.js, panels.js, config.js, index.html
config/scene_builder/semiconductor_fab_mes_poc.yaml  644 equipment build spec
config/agent_server.json     agent channel config (multiagent SSE, separate plane)
tests/                       contract and merge tests, pytest, Kit-free
```

## 2. Core modules and duties

### Relay

| Module | Duty |
|---|---|
| `main.py:27-29` | Creates the FastAPI app, mounts `health_router` and `telemetry_router` |
| `app/composition.py:228-482` | `RelayComposition` owns startup, shutdown, pump loop, pause, resume, flush |
| `app/composition.py:345-360` | Pump loop ticks every 50 ms and skips while paused |
| `app/services/telemetry/mock_provider.py` | Deterministic per-stream generator, seed 42, seq from 0 |
| `app/services/telemetry/scheduler.py` | Emits one point per due stream per tick into the sink |
| `app/services/telemetry/anomaly_engine.py` | Pure anomaly math, sets `quality=BAD`, never mutates input |
| `app/services/transport/message_queue.py` | `StreamStore`, bounded at 20000, oldest evicted first |
| `app/services/transport/batcher.py` | Packs points by count (100) and bytes (55320), wire shape fixed |
| `app/services/transport/http_client.py` | Single shared `httpx` client, Bearer header, status decision table |
| `app/services/transport/dispatcher.py` | Semaphore (8) plus token bucket (100 rps) |
| `app/services/transport/transport_service.py` | Non-blocking publish, flush, sender loop, bounded shutdown drain |
| `app/core/config.py:34-76` | `Settings.load` fails fast on missing URL or unreadable files |

### Isaac

| Module | Duty |
|---|---|
| `exts/vantiq.client/vantiq_kit/extension.py:176-292` | `_cmd_start` order: config, scene, registry sync, runtime bind, server, tick sub |
| `exts/vantiq.client/vantiq_kit/kit/tick.py:163-210` | `tick` order: poll channels, drain ingest, merge, publish snapshot, drain runs |
| `core/vantiq_core/comms/product/server.py` | Loopback `ThreadingHTTPServer`, static files plus `/api/*` |
| `core/vantiq_core/comms/product/api.py:213-369` | Router for health, machines-data, ingest, selection, simulation, events, results |
| `core/vantiq_core/comms/product/ingest.py` | Envelope validation, `IngestStore`, merge into readings |
| `core/vantiq_core/telemetry/runtime_registry.py` | Per-signal last-good state, dedup, stale rules, never raises |
| `core/vantiq_core/comms/product/snapshot.py` | Builds snapshots, promotes relay `extra_fields` to physics fields |
| `core/vantiq_core/scene/prim_registry.py` | Syncs bindings into `MachineRegistry`, fresh build per reload |
| `web/js/app.js` | Polls health, machines-data, selection; renders table, detail, charts |
| `web/js/charts.js` | Ring buffers, signal render, dial render |

## 3. Working features

Relay:

- Deterministic generation of about 10302 streams across 644 equipment and 27 types (`mock_provider.py:110-114`, `scheduler.py:50-85`).
- Bounded queue with oldest-first eviction (`message_queue.py:44-54`).
- Count plus byte batching (`batcher.py:67-90`).
- Status decision table: 2xx send, 413 split, 429 retry, 5xx retry, other 4xx drop (`http_client.py:22-37`).
- Retry with backoff, Retry-After cap 5 s (`transport_service.py:192-272`, `dispatcher.py:82`).
- Bounded shutdown drain with manifest (`transport_service.py:329-364`).
- Pause, resume, flush controls (`telemetry_router.py:33-49`).
- Bearer auth passthrough (`http_client.py:87-88`, `tests/test_isaac_token.py`).
- Schema to yaml alignment audit (`tools/check_schema_alignment.py`, measured 644/644 overlap).

Isaac:

- Scene load from USD stamps with yaml override (`metadata_reader.py:111-176`).
- Registry sync with keep-first duplicates (`prim_registry.py:331-377`).
- Ingest validation and bounded store (`ingest.py:104-211`).
- Tick merge with 500 per-tick drain budget and `known_ids` gate (`tick.py:177-195`).
- Snapshot build with relay overlay (`snapshot.py:203-333`).
- Browser table, detail panel, charts, dial (`app.js`, `charts.js`).
- Selection from browser click to USD prim (`selection.py`, `api.py:277-293`).
- WebRTC stream view with boot gate (`app.js` stream section).

Link:

- Relay POST to Isaac `POST /api/ingest` verified live with a probe batch (`202`, `accepted_count: 1`).
- Relay `.env` points at the Windows gateway IP because WSL loopback does not reach the Windows host (see 8.2).

## 4. Unfinished features

- Relay delivery runs but the relay process still needs a restart to pick up the fixed URL. No `sent > 0` observed yet in the summary log.
- Seven transport config keys parse but change nothing (see 8.1).
- Relay README documents `/ops/*` routes that do not exist. Real routes use `/api/transport/*` and `/api/telemetry/*`.
- No WebSocket anywhere. The assumed chain names WebSocket, but transport is HTTP polling on both legs.
- Relay values never reach USD prims. They stop at snapshot physics fields.
- String and bool relay signals render as text only, never in charts, dial, or status.
- Relay `quality: BAD` has no field in snapshots, so bad points draw like good points.
- Agent channel code exists (`comms/agent/*`) but the extension does not start it. No SSE traffic flows from Kit.
- Isaac README still describes the old fault injection and SSE action pipeline, which the router no longer serves.
- `tests/test_local_web.py` fails at collection with a stale import. Excluded from runs.
- Live gateway IP can change on WSL restart with no automation to follow it.

## 5. Data flow

```mermaid
flowchart LR
  subgraph RELAY["relay"]
    SCH[equipment_schema.json<br/>anomaly_rules.json]
    GEN[MockProvider + Scheduler<br/>tick 50ms, seed 42]
    Q[StreamStore<br/>max 20000, oldest evicted]
    LIM[Dispatcher<br/>semaphore 8, 100 rps]
    TX[IngestClient<br/>POST batch, Bearer]
    SCH --> GEN
    GEN --> Q
    Q --> LIM
    LIM --> TX
  end
  subgraph ISAAC["isaac product plane"]
    ING[POST /api/ingest<br/>validate + auth]
    STORE[IngestStore<br/>max 10000, dedup + stale]
    RT[EquipmentRuntimeRegistry<br/>per-signal last-good]
    SNAP[build_snapshot<br/>extra to physics fields]
    HTTP[GET /api/machines-data<br/>poll 2s + 250ms]
    ING --> STORE
    STORE --> RT
    RT --> SNAP
    SNAP --> HTTP
  end
  TX -->|HTTP POST batch| ING
  HTTP --> WEB[Browser UI<br/>table, detail, charts]
  USD[USD scene readings<br/>Kit channels] --> SNAP
```

Step status against the assumed chain:

- Mock data: done (`data/telemetry/*`).
- Relay generator: done (`mock_provider.py`, `scheduler.py`).
- Relay queue: done (`message_queue.py`).
- Rate limiter and semaphore: done (`dispatcher.py`).
- Transport: done (`http_client.py`), delivery fixed, restart pending.
- Isaac product server: done (`server.py`, `api.py:295-359`).
- WebSocket: missing. No WebSocket server or client exists in either repo.
- Kit extension merge: done (`tick.py:177-195`).
- Equipment USD prim writes from relay: missing by design. Relay feeds snapshots only.
- Web UI: done for numeric signals (`app.js`, `charts.js`).
- Equipment detail: done for numeric signals, text only for string and bool.

## 6. Call chain per step

| Step | File | Function | Line |
|---|---|---|---|
| Generate tick | `app/composition.py` | `_pump_loop` | 345 |
| Produce due streams | `app/services/telemetry/scheduler.py` | `tick_produce` | 50 |
| Emit point | `app/services/telemetry/mock_provider.py` | `next`, `_emit` | 224, 280 |
| Queue | `app/services/transport/transport_service.py` | `publish` | 82 |
| Pack batch | `app/services/transport/batcher.py` | `split_batches` | 67 |
| POST batch | `app/services/transport/http_client.py` | `post_batch` | 83 |
| Validate envelope | `core/vantiq_core/comms/product/ingest.py` | `validate_ingest_envelope` | 104 |
| Store message | `core/vantiq_core/comms/product/ingest.py` | `IngestStore.put` | 162 |
| Drain per tick | `exts/vantiq.client/vantiq_kit/kit/tick.py` | `tick`, `_drain_store` | 163, 145 |
| Merge to runtime | `exts/vantiq.client/vantiq_kit/kit/tick.py` | `_ingest_into_runtime` | 110 |
| Apply message | `core/vantiq_core/telemetry/runtime_registry.py` | `ingest_message` | 233 |
| Build snapshot | `core/vantiq_core/comms/product/snapshot.py` | `build_snapshot` | 203 |
| Serve machines | `core/vantiq_core/comms/product/snapshot.py` | `machines_data_response` | 360 |
| Route ingest | `core/vantiq_core/comms/product/api.py` | `Router.handle` | 295 |
| Render charts | `web/js/app.js`, `web/js/charts.js` | `chartUpdate`, `renderSignal` | app 331, charts 44 |

## 7. Tests and run commands

Relay run:

```bash
cd /home/jinx/projects/vantiq-relayserver/vantiq-relayserver
.venv/bin/python -m pytest tests/ -q
python main.py
```

Relay tests: 12 files, 76 tests. Contract, telemetry, transport, scheduler, integration against stdlib mock ingest, performance budgets, token passthrough, summary format. No network, deterministic.

Isaac run:

```bash
cd /mnt/d/nvidia/vantiq-isaacsim
./.venv/bin/python -m pytest tests/ -q --ignore=tests/test_local_web.py
```

Isaac tests: contract, ingest, runtime registry, tick merge, snapshot relay, relay mapping, web compat (JSON contract plus a node harness for the charts ring buffer). Browser rendering is out of scope and not faked. Kit scene behavior needs the Windows smoke run.

Known broken: `tests/test_local_web.py` fails at collection (`vantiq_core.api` import). Pre-existing, excluded.

Alignment audit:

```bash
cd /home/jinx/projects/vantiq-relayserver/vantiq-relayserver
python3 tools/check_schema_alignment.py \
  --schema data/telemetry/equipment_schema.json \
  --catalog-yaml /mnt/d/nvidia/vantiq-isaacsim/config/scene_builder/semiconductor_fab_mes_poc.yaml
```

Last measured result: `|relay| = 644`, `|yaml| = 644`, overlap 644.

## 8. Confirmed technical problems

### 8.1 Relay config keys with no effect

`TransportTuning` stores these, but the pipeline never reads them. Changing them changes nothing.

- `batch.min_count` (50)
- `batch.chunk_bytes` non-default values (code uses its own 55320)
- `batch.body_cap` beyond validation
- `rate.bucket` (code uses `max(rps, semaphore)`)
- `queue.ttl_s` non-default values
- `retry.max_attempts` and `retry.base_ms` non-default values (code hardcodes 5 and 0.2 s)
- `logging.summary_interval_s` (loader never parses the `logging` section, always 5 s)

### 8.2 WSL loopback does not reach the Windows product server

WSL `127.0.0.1:3000` refuses connections (nothing listens in the WSL net namespace). The product server runs on Windows. Fix applied: relay `.env` now uses the WSL gateway IP. Verified with `GET /api/health` (200, `state: ready`) and a probe `POST /api/ingest` (202, accepted 1). The relay process needs a restart to load the new URL. The gateway IP can change on WSL restart.

### 8.3 Relay README route table is wrong

README lists `/ops/pause`, `/ops/resume`, `/ops/flush`, `/ops/summary`, `/ops/shutdown`. The code serves `/api/transport/pause`, `/api/transport/resume`, `/api/transport/flush`, `/api/telemetry/stats`, `/api/telemetry/latest`, `/health`, `/ready`. No shutdown endpoint exists.

### 8.4 Isaac README describes a removed pipeline

README test sequence (Inject Fault, `SLOW_CONVEYOR`, SSE actions, `RECOVERED`) matches neither the router (only start, pause, reset) nor the extension (no agent pipeline startup). The agent SSE contract in `docs/api-contract.md` only exists in `comms/agent/*`, which Kit never starts.

### 8.5 Relay non-numeric signals do not chart

Snapshots carry string and bool relay channels as physics fields, but the UI `numericFields` filter drops them from charts, dial, and status. Detail grid shows them as text. No hint tells the reader a signal exists but cannot chart.

### 8.6 Relay quality never reaches the screen

`Field` has no quality member, and the merge drops it. `BAD` points draw exactly like `GOOD` points. Threshold state (`warn`, `crit`) arrives from static bindings, not from messages.

### 8.7 Snapshot payload is large

All 644 machines ship in every `machines-data` response (about 194 KB observed), polled about 4.5 times per second across the two loops. Rendering cuts at 50 rows, but the transfer does not.

## 9. File guidance for later work

Keep untouched unless the task says otherwise:

- `app/services/telemetry/*` (generation is verified and pinned by tests)
- `core/vantiq_core/telemetry/runtime_registry.py` (merge semantics pinned by tests)
- `core/vantiq_core/comms/product/ingest.py` (validation pinned by tests)
- `exts/vantiq.client/vantiq_kit/kit/tick.py` (merge path verified)
- `tests/*` in both repos

Edit here for the listed problems:

- `configs/transport.json` plus `app/composition.py:166-198` plus `app/services/transport/*` for 8.1 (wire the knobs or delete them from config and README)
- `README.md` (relay) for 8.3
- `README.md` plus `docs/api-contract.md` (isaac) for 8.4
- `web/js/app.js` `numericFields` and `computeStatus` for 8.5
- `core/vantiq_core/comms/product/snapshot.py` field shape plus `web/js/app.js` render for 8.6
- `core/vantiq_core/comms/product/snapshot.py` `machines_data_response` plus `web/js/app.js` poll loops for 8.7
- `tests/test_local_web.py` or delete it for the collection error
- Relay `.env` `PRODUCT_INGEST_URL` for 8.2 when the gateway IP changes

## 10. Top unfinished work, ordered

1. Restart the relay process and confirm `sent` rises and machine field counts grow. Nothing else matters until delivery flows.
2. Fix 8.2 durably. Either document the gateway IP lookup or automate it. A changed IP silently returns the queue to full and drops everything.
3. Fix 8.6 or document it. Drawing `BAD` like `GOOD` misleads the reader. Either carry quality to the screen or state that the UI ignores it.
4. Fix 8.1. Wire the seven dead knobs or remove them from config and README. Dead knobs will waste the next tuning session.
5. Fix 8.3 and 8.4. Both READMEs describe systems that do not exist. The next reader will build on fiction.
6. Decide the WebSocket question. The assumed chain names it, the code has none. Either scope it out in writing or schedule it.
7. Decide whether relay values should ever write USD prims. Current answer is snapshots only. If a demo needs prim motion from relay data, that is new Kit work.
8. Address 8.5. Either chart non-numeric signals or label the numeric-only contract in the UI.
9. Fix or delete `tests/test_local_web.py`. A red collection poisons every full-suite run.
10. Trim 8.7. Page, filter, or slow the machines-data polling before the machine count grows.
