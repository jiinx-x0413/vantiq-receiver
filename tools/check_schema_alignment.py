#!/usr/bin/env python3
"""Check relay equipment_schema alignment against the scene catalog / live scene.

Compares three ID sets (relay schema, YAML catalog, live machines-data API)
and prints intersection stats. Exits nonzero on zero overlap or count
mismatch. Standalone: stdlib + json + yaml only (PyYAML if available,
else a minimal top-level-section parser). Never imports relay app code.

Usage:
  check_schema_alignment.py --schema data/telemetry/equipment_schema.json \\
      --catalog-yaml /path/to/semiconductor_fab_mes_poc.yaml [--live-url URL]
"""

import argparse
import collections
import json
import re
import sys
import urllib.request

ID_SCHEME = re.compile(r"^[A-Z][A-Z0-9_]*_\d{3}$")


def load_schema_ids(path):
    with open(path) as fh:
        schema = json.load(fh)
    return [e["equipment_id"] for e in schema["equipment"]]


def load_catalog_ids(path):
    """IDs from the top-level `equipment:` list (`- id: ...` entries)."""
    try:
        import yaml  # PyYAML (present in relay .venv)
    except ImportError:
        yaml = None
    if yaml is not None:
        with open(path) as fh:
            doc = yaml.safe_load(fh)
        return [e["id"] for e in doc.get("equipment", [])]
    # Minimal fallback: collect `- id:` lines inside the top-level
    # `equipment:` section only (stops at the next top-level key).
    ids, in_section = [], False
    with open(path) as fh:
        for line in fh:
            if re.match(r"^equipment\s*:", line):
                in_section = True
                continue
            if in_section and re.match(r"^\S", line):
                break
            m = re.match(r"^\s*-\s+id:\s+([A-Za-z0-9_]+)\s*$", line)
            if in_section and m:
                ids.append(m.group(1))
    return ids


def load_live_ids(url, timeout=10):
    req = urllib.request.Request(url, headers={"Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        payload = json.load(resp)
    machines = payload["machines"] if isinstance(payload, dict) else payload
    return [m["machine_id"] for m in machines]


def prefix_counts(ids):
    return dict(sorted(collections.Counter(
        i.rsplit("_", 1)[0] for i in ids).items()))


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--schema", required=True)
    ap.add_argument("--catalog-yaml", default=None)
    ap.add_argument("--live-url", default=None)
    ap.add_argument("--limit-note", default="100",
                    help="known API page cap for the live endpoint")
    args = ap.parse_args()
    if not args.catalog_yaml and not args.live_url:
        ap.error("need at least one of --catalog-yaml / --live-url")

    failures = []
    relay_ids = load_schema_ids(args.schema)
    s_relay = set(relay_ids)
    print(f"|relay| = {len(s_relay)} (entries {len(relay_ids)})")

    if args.catalog_yaml:
        yaml_ids = load_catalog_ids(args.catalog_yaml)
        s_yaml = set(yaml_ids)
        print(f"|yaml|  = {len(s_yaml)} (entries {len(yaml_ids)})")
        print(f"yaml scheme-match: "
              f"{sum(1 for i in yaml_ids if ID_SCHEME.match(i))}/{len(yaml_ids)}")
        print(f"yaml per-prefix: {prefix_counts(yaml_ids)}")
        overlap = len(s_yaml & s_relay)
        print(f"yaml∩relay = {overlap}")
        if len(relay_ids) != len(yaml_ids):
            failures.append(
                f"count mismatch: relay {len(relay_ids)} != yaml {len(yaml_ids)}")
        if overlap == 0:
            failures.append("zero overlap: yaml∩relay is empty "
                            "(all relay traffic would be skipped_unknown)")

    if args.live_url:
        try:
            live_ids = load_live_ids(args.live_url)
        except Exception as exc:  # noqa: BLE001 - report, don't crash
            print(f"live fetch FAILED: {exc}")
            failures.append(f"live unreachable: {exc}")
            live_ids = []
        if live_ids:
            s_live = set(live_ids)
            print(f"|live|  = {len(s_live)} (entries {len(live_ids)}; "
                  f"API caps at ~{args.limit_note} — sample may be partial)")
            print(f"live scheme-match: "
                  f"{sum(1 for i in live_ids if ID_SCHEME.match(i))}/{len(live_ids)}")
            print(f"live per-prefix: {prefix_counts(live_ids)}")
            if args.catalog_yaml:
                s_yaml = set(load_catalog_ids(args.catalog_yaml))
                print(f"live∩yaml = {len(s_live & s_yaml)} "
                      f"(subset: {s_live <= s_yaml})")
                missing = sorted(s_live - s_yaml)[:10]
                if missing:
                    failures.append(f"live IDs missing from yaml: {missing}")
            overlap = len(s_live & s_relay)
            print(f"live∩relay = {overlap}")
            if overlap == 0:
                failures.append("zero overlap: live∩relay is empty")

    if failures:
        print("FAIL:")
        for f in failures:
            print(f"  - {f}")
        return 1
    print("OK: schema aligns with catalog/live.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
