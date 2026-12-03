# Config design: config-driven generation

YAML only. Nothing is connected to the generator service. The YAML
mirrors the existing JSON schemas exactly and the JSON stays
authoritative until the connection step.

## 1. Premise correction

The assumed `data/sensor-data/` tree with kafka, mqtt, and rest
markdown schemas does not exist. Verified by listing the repo: `data/`
holds only `telemetry/` with `equipment_schema.json` and
`anomaly_rules.json`. No kafka or mqtt code, config, or dependency
exists either. Inventing protocol markdowns would break the rule
against guessing fields, so this design maps the real schemas only.

Real sources:
- `data/telemetry/equipment_schema.json` (4.2 MB, schema_version 1.0,
  27 types, 644 equipment, 10302 signals, every rule drift_noise)
- `data/telemetry/anomaly_rules.json` (4 rules, all prob_per_tick,
  all BAD quality)

## 2. YAML mapping

One file: `data/telemetry/generation.yaml` (2.3 MB). Single file
because the loader it will feed reads one document today, and one
generated file cannot drift from itself. Generated scriptedly from the
JSON, never hand-edited into existence. No per-protocol split exists
because only one transport exists: HTTP POST, so `protocol: rest`
everywhere.

Top level: `schema_version`, `source_schema`, `protocol`,
`payload_mapping` (documented wire shape, not an executable template),
`equipment` (644 entries).

Per equipment: `equipment_id`, `equipment_type`, `schema_id`
(`1.0/<type>`, origin preserved verbatim), `enabled` (true for all;
the source has no disabled concept), `signals` (14 to 18 entries).

Per signal: `signal_id` (existing key kept as the field name),
`data_type` (all float in source), `unit`, `interval_ms` (from
`update_interval_ms`), `initial_value`, `min` and `max` (from
`normal_range`), `generation` with `kind`, `drift_per_s`, `noise_std`.

Left out on purpose: `precision` is in no source. Anomaly rule ids
are not copied per equipment because rules match by `signal_match`
regex at generation time; duplicating the match would create a second
list to keep in sync.

## 3. Per-type signal table

Every type carries 14 to 18 signals per equipment (14 plus index mod
5). Counts: types 00 to 22 hold 24 equipment each, types 23 to 26 hold
23 each. Total 644 equipment, 10302 signals. 18 distinct units across
all signals.

## 4. Config field reference

- `schema_version`: mirrors the source schema version. Loader must
  reject a mismatch instead of guessing.
- `source_schema`: path of the JSON this file was generated from.
- `protocol`: always `rest` until a second transport exists in code.
- `payload_mapping`: reference copy of the batcher wire shape for
  authors. The batcher stays the only code that builds wire dicts.
- `equipment_id`: `^[A-Z][A-Z0-9_]*_\d{3}$`, unique across the file.
- `equipment_type`: one of the 27 source types.
- `schema_id`: `1.0/<equipment_type>`.
- `enabled`: boolean. False excludes the equipment at generation time
  once connected. All true today.
- `signal_id`: unique within its equipment.
- `data_type`: float, int, str, or bool.
- `unit`: non-empty string from source.
- `interval_ms`: integer above zero.
- `initial_value`: never null,JSON scalar.
- `min`, `max`: numbers with min not above max.
- `generation.kind`: `drift_noise` only. Anything else fails
  validation because no runner implements it.
- `generation.drift_per_s`, `generation.noise_std`: numbers, noise not
  negative in source.

## 5. Generator strategies

One strategy exists in source and in code: `drift_noise`, defined in
`value_generator.py` as previous plus drift times dt plus gaussian
noise. The same module holds any other kind at its previous value
(identity). That fallback is the documented extension path for a
future `constant` kind, not a second implemented strategy. No
`random_range`, `sine_wave`, `random_walk`, `periodic`, or
`discrete_state` kind is configured because no code runs them and no
schema asks for them. Adding a kind means implementing it in the
value stepper, pinning it with a test, then allowing it here, in that
order.

## 6. Validation results

Inline check, no new repo files, run after generation:

- 644 equipment, ids unique, all match the ID scheme.
- Type set equals the 27 source types exactly.
- 10302 signals, ids unique per equipment, sets equal per equipment.
- Every interval, initial, unit, type, range, drift, and noise value
  equals the JSON source exactly.
- Kind is `drift_noise` on all 10302 signals.
- Example wire message carries every key the ingest validator
  requires.
- Failures: 0.

## 7. Adding equipment

1. Add the entry to `data/telemetry/equipment_schema.json`, following
   the loader rules (ids, signals, ranges, rule dict).
2. Regenerate with the script in the appendix. Never edit the YAML by
   hand for schema changes; hand edits and the JSON will diverge.
3. Re-run the validation block. Counts must move exactly with the edit.
4. Direct YAML edits are allowed only for `enabled` toggles, which
   have no JSON counterpart. Everything else flows JSON to YAML.

## Appendix: generation script

Saved derivation, kept here so the file stays reproducible. It reads
the JSON, copies identity, timing, range, and rule fields verbatim,
and dumps one YAML document.

```python
import json
import yaml

SRC = "data/telemetry/equipment_schema.json"
DST = "data/telemetry/generation.yaml"

schema = json.load(open(SRC))

doc = {
    "schema_version": schema.get("schema_version", "1.0"),
    "source_schema": SRC,
    "protocol": "rest",
    "payload_mapping": {
        "batch": {
            "schema_version": 'const "1.0"',
            "batch_id": "new per attempt, stable message_ids across retries",
            "sent_at": "rfc3339 now",
            "messages": "1..500 wire messages",
        },
        "message": {
            "message_id": "stable per emission",
            "equipment_id": "equipment.equipment_id",
            "equipment_type": "equipment.equipment_type",
            "signal_id": "signal.signal_id",
            "value": "generated, never null",
            "unit": "signal.unit",
            "quality": "GOOD unless an anomaly rule fires",
            "event_time": "rfc3339 emission time",
            "sequence": "per-stream monotonic from 0",
            "source": "generator name",
        },
    },
    "equipment": [],
}

for eq in schema["equipment"]:
    entry = {
        "equipment_id": eq["equipment_id"],
        "equipment_type": eq["equipment_type"],
        "schema_id": "%s/%s" % (doc["schema_version"], eq["equipment_type"]),
        "enabled": True,
        "signals": [],
    }
    for s in eq["signals"]:
        rule = s.get("generation_rule", {}) or {}
        lo, hi = s["normal_range"]
        entry["signals"].append({
            "signal_id": s["signal_id"],
            "data_type": s["data_type"],
            "unit": s["unit"],
            "interval_ms": s["update_interval_ms"],
            "initial_value": s["initial_value"],
            "min": lo,
            "max": hi,
            "generation": {
                "kind": rule.get("kind"),
                "drift_per_s": rule.get("drift_per_s", 0.0),
                "noise_std": rule.get("noise_std", 0.0),
            },
        })
    doc["equipment"].append(entry)

with open(DST, "w", encoding="utf-8") as fh:
    yaml.safe_dump(doc, fh, sort_keys=False, allow_unicode=True,
                   default_flow_style=False)
print("wrote", DST)
```

## Addendum: sensor-data and event-policies landed on origin/main

After this stage was written, the remote added two trees that change
the premise in section 1 but not the design.

- `data/sensor-data/<equipment>/<Protocol>/*.md`: per-equipment,
  per-protocol (Kafka, MQTT) payload specs with schema dialects and
  mock payloads. Wire-format documentation, not a generation source.
- `data/event-policies/*.yaml`: composite event-detection rules per
  equipment type (thresholds, windows, hysteresis, debounce,
  cooldown). Detection policy, not value generation.

No duplication with `generation.yaml`: values versus detection rules
versus wire examples are three different concerns. Two gaps to close
later, neither urgent for the current path. First, signal names
differ: sensor-data uses semantic names such as
`servo_motor_current_a` while the generator emits `sig-00` through
`sig-17`. Somebody has to map one onto the other before protocol
dialects can drive generation. Second, the new YAMLs are not
validated by any loader yet. Both belong to a future connection step,
not to this config.
