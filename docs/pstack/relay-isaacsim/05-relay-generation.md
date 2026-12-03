# Relay generation: config-driven service

New package `app/services/data_generation`, wired into composition.
Routes and endpoints unchanged. Existing provider, scheduler, and
transport internals untouched.

## 1. Final module structure

```
app/services/data_generation/
├── __init__.py              re-exports the facade only
├── exceptions.py            ConfigLoadError, ConfigValidationError,
│                            UnknownEquipmentError, UnknownStrategyError,
│                            GenerationError (all extend DataGenerationError)
├── models.py                GenerationConfig, EquipmentConfig,
│                            SignalConfig, GenerationRule (frozen dataclasses)
├── config_loader.py         YAML load, equipment lookup, translate to
│                            provider dicts
├── config_validator.py      pure semantic validation, details on failure
├── generator_registry.py    kind to step-function map (drift_noise only)
└── facade.py                owns provider, scheduler, bounded outbox
```

Deliberately absent: a second scheduler and a second per-signal
stepper. The existing `Scheduler` already owns interval management
with at most one task, and `value_generator.step_value` already owns
stepping. Duplicating either would create two ways to generate.
`config_loader.to_schema_dicts` is the single translation point, and
the registry is the single strategy map, so no if/else chain can grow
elsewhere.

## 2. Class duties

- `GenerationConfig.get(equipment_id)`: the only lookup. Unknown ids
  raise `UnknownEquipmentError`. No silent None path.
- `load_generation_config(path)`: reads and shapes the YAML. File,
  parse, and structural problems raise `ConfigLoadError` with the path
  in the message.
- `validate_config(config)`: checks ids, types, intervals, min/max,
  duplicate signals, and strategy names. Returns counts, raises
  `ConfigValidationError` with a details list. No I/O, no provider
  imports.
- `lookup(kind)`: registry access. Unknown kinds raise
  `UnknownStrategyError` instead of silently holding or drifting.
- `DataGenerationFacade`: `initialize` loads, validates, translates,
  and builds the provider plus scheduler in that order and fails
  before returning on any bad input. `tick_produce` drives one pump
  tick and buffers points. `generate_batch` drains the bounded outbox
  oldest first. `get_equipment_state` returns last buffered point per
  signal for one equipment. `start` and `stop` delegate to the
  scheduler. No transport import anywhere in the package.

## 3. Facade API

`initialize(yaml_path, seed, anomaly_rules, boot_id, tick_ms,
outbox_max)` is the only constructor path. `tick_produce(now_ms)`
returns points and buffers them. `generate_batch(limit)` pulls at most
`limit` buffered points. `get_equipment_state(equipment_id)` reads the
last buffered point per signal. `snapshot` and `stats` expose
produced totals, outbox depth, drops, and known strategies. `start`
and `stop` control the scheduler pump. Routers never import the
package; composition owns the one facade instance.

## 4. Config loading

Loader first, validator second, always in that order. The loader
accepts shape errors only as `ConfigLoadError`. The validator accepts
a loaded config and returns `{"equipment", "signals", "errors"}` or
raises with details. Translation to the provider shape happens in
`to_schema_dicts` and nowhere else, so the schema keys the old
provider expects stay in one function.

## 5. Scheduler approach

No new scheduler. The existing `Scheduler(provider, tick_ms, sink)`
drives ticks, at most one background task, single catch-up
reschedule. The facade passes its bounded ingest method as the sink
and composition keeps owning the external pump loop, calling
`facade.tick_produce` then publishing each returned point to the
transport. Pause and flush behavior in composition is unchanged.

Backpressure is a counter, not a block: the outbox holds at most
`outbox_max` points (default 1000), evicts oldest on overflow, and
reports `outbox_dropped`. The 80 percent drop observed at full rate is
latest-wins coalescing in the transport queue, unchanged by this
stage. Matching generation to delivery stays an open item from the
contract build order.

## 6. Generator strategies

One registered strategy: `drift_noise`, delegating to the existing
value stepper. Unknown kinds raise at lookup, and validation rejects
them before a provider is ever built. The identity hold for unknown
rules in the old stepper is documented as the extension path for a
future `constant` kind, not a second strategy today. Adding a kind
means registering one function, pinning it with a test, and allowing
the name in the validator, in that order.

## 7. Router connection

Composition builds the facade from `GENERATION_YAML_PATH` in
`_build_facade` and drives it from the existing pump loop. Router
code is untouched: `health`, `ready`, `latest`, `telemetry_stats`,
`pause`, `resume`, and `flush` call the same composition methods.
`latest` still serves the composition deque fed per published point.
`telemetry_stats` reads the facade snapshot, which carries the
scheduler snapshot plus outbox depth and drops.

New required setting `GENERATION_YAML_PATH` fails fast like the other
pointers. Documented in `.env.example` and the README table. The old
JSON schema file stays on disk: tests pin it, and the YAML was
generated from it verbatim.

## 8. Test results

97 passed, full suite, no skips beyond the pre-existing broken
`test_local_web` collection ignore. New tests: config load and
validate (12), registry and facade (7), wiring through composition
(2). Three existing tests needed the new pointer or fresh timestamps
after the contract changed; their intent is unchanged.

Fail-first evidence: the config suite failed on collection before the
package existed. The stale-timestamp fallout in the tick suite failed
after the TTL change and passed after the fixture fix, which is the
same red-green pair in reverse order and is recorded here as such.

## 9. Performance and memory

Facade init on the real 2.3 MB YAML: 3.4 s one time, 10302 streams,
process RSS 181 MB. First tick at 2000 ms produced 6869 points in
34 ms. Steady-state cost is unchanged from the old path because it is
the same provider and scheduler under a new constructor. No new
tasks, no new threads, no new queues beyond the bounded outbox.

## 10. Adding equipment

Follow the 04 doc: add to the JSON schema, regenerate the YAML with
the recorded script, re-run validation, confirm counts. Direct YAML
edits are for `enabled` toggles only. A new strategy needs an
implementation, a test, and a validator line before any config may
name it.
