# Run gateway ingest with composition

This guide wires the gateway input plane into the app. It covers the `DATA_SOURCE` switch, the sender config copy, run commands, and what stays unfinished.

## Pick the input mode

Set one variable before starting uvicorn. The default is `generate`.

```powershell
$env:DATA_SOURCE="generate"  # mock generation, existing behavior
$env:DATA_SOURCE="gateway"   # Kafka, MQTT, REST through the shared output pipe
uvicorn main:app --host 0.0.0.0 --port 8001
```

Any other value fails at startup. An empty value fails too. The error names the bad value.

`.env` works the same way. Add one line.

```text
DATA_SOURCE=gateway
```

Real env vars win over `.env`. The loader merges both and validates once.

## How the branch works

`Settings.data_source` is `Literal["generate", "gateway"]`. Pydantic rejects the rest, and `Settings.load()` wraps the failure as `RuntimeError`. Validation lives at this boundary only. No other code rechecks the value.

`RelayComposition.startup()` builds the output pipe first. `TransportService` and its async context sit above the branch, so both modes post through the same `POST /api/ingest` sender. Then exactly one arm runs.

Generate arm. The facade, event service, delivery, and the single pump loop start. This path is byte-identical to the old startup.

Gateway arm. No facade and no pump task. The arm builds `GatewayIngressService` with `publish=self._ingest_point` and `epoch_base=self._epoch`, derives the queue bound as `floor(queue_max_depth * 0.25)`, loads routes from the gateway config copy, constructs the Kafka and MQTT adapters, and starts ingress then adapters in order. A start failure stops what already started, in reverse, and raises. The plane is all-or-nothing by default. A degraded mode with a subset of adapters is a later operator call, not this change.

Shutdown reverses the order. Adapters stop first, then ingress drains its leftovers, then the existing path runs. Counters reset to empty so a second startup starts clean.

`telemetry_stats()` grows one key. `payload["gateway"]` appears only when ingress exists, with `submitted`, `dropped_invalid`, `dedup_hit`, and `published`. Existing keys keep their names.

## Sender config copy

The copy lives at `configs/sender-config.yaml`. It is byte-identical to `D:/vantiq/vantiq-mockdata/mock-sender/sender-config.yaml` (SHA256 `D75FFB7C...1E1CC` at integration time). No destination file existed, so nothing merged.

The real validator passes on the copy. Run it from the mockdata repo root.

```powershell
python mock-sender/build_config.py --check
```

Expected output ends with `검증 통과`. At integration time it printed message reproduction `1815/1815`, transport settings `162/162`, and policy inputs `89`. Topic, path, and header values stay in this file. Adapter code holds no copies.

## Adapter lifecycle

REST is always mounted. `main.py` mounts the gateway app at `/` after the existing routers, so main routes win and only the telemetry ingestion path falls through. The per-request submit reads the live ingress. Generate mode answers `503 gateway mode inactive`. A bad equipment id answers `400`. A full queue answers `429` with `Retry-After: 1`. Oversize answers `413`.

Kafka and MQTT adapters are framing shims. Their constructors take a client object and never import a client library. Builders in `composition.py` lazy-import `kafka.KafkaConsumer` and `paho.mqtt.client.Client`. A missing library raises `RuntimeError` that names the extra. Gateway startup therefore fails fast here with `gateway mode requires the 'kafka' extra (kafka-python is not installed)`. This is the honest state until brokers and libraries land.

## Test results

Run the gateway contract plus the config contract.

```powershell
.venv\Scripts\python.exe -m pytest tests/test_gateway_settings.py tests/test_gateway_normalize.py tests/test_gateway_sequence.py tests/test_gateway_kafka.py tests/test_gateway_mqtt.py tests/test_gateway_rest.py tests/test_gateway_pipeline.py tests/test_gateway_generate_regression.py tests/test_config.py -p no:cacheprovider
```

Result at integration time is `63 passed`. The five `test_gateway_settings` tests failed before this change and pass now. The gateway B-H tests still pass. Live probes confirm generate boots with facade, pump, transport, and `gateway_ingress=None`, and gateway fails fast with the kafka-extra message above. A mount-order probe confirms `GET /api/telemetry/latest` still returns `200` and the gateway path returns `503` in generate mode.

Two failures in the wider suite predate this work and reproduce on the base commit. `test_rps_limit_throttles` is timing flaky. `test_readme_exists_and_covers_contract` fails decoding README as cp949. Neither touches this diff.

## Changed files

Tracked edits are `app/core/config.py`, `app/composition.py`, and `main.py`. New files are `configs/sender-config.yaml`, the `app/services/gateway_ingest/` tree, `tests/test_gateway_*.py`, and the `docs/engineering/gateway-ingest/` notes. `data_generation/`, `transport/`, `telemetry/`, and the ingest envelope are untouched.

## What stays open

Broker connections need client libraries, broker addresses, and credentials, none of which exist in this repo yet. The 45-partition list is a 15x3 provisioning default awaiting a broker read. REST skip counters have no sender-visible channel. The exact-second watermark question in the Isaac store sits outside this repo. The `/arena` review takes this doc plus the test output as its input.

---

### Next stage handoff

For the arena reviewer: the contract is the 49 gateway tests plus `tests/test_config.py`, all green per the command above. The seam under review is the `startup()` branch in `app/composition.py`, the two lazy client builders, and the mount in `main.py`. Anything outside `config.py`, `composition.py`, `main.py`, `gateway_ingest/`, `configs/sender-config.yaml`, and `tests/test_gateway_*.py` is out of scope and must read clean in the diff.
