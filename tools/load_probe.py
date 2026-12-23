"""Synthetic load probe for the receiver REST report lane (8081).

Posts fab-report-shaped bodies at a target rate and reports latency
percentiles + status-code mix. Receiver must already be running
(run.bat). This is a smoke/load tool, not part of the relay path.

Example:
  .venv\\Scripts\\python.exe tools\\load_probe.py --rate 50 --duration 10
"""
from __future__ import annotations

import argparse
import json
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone


def _iso_now() -> str:
    now = datetime.now(timezone.utc)
    return now.strftime("%Y-%m-%dT%H:%M:%S.") + f"{now.microsecond // 1000:03d}Z"


def _body(i: int, run_id: str) -> dict:
    return {
        "RunId": run_id,
        "MessageId": f"probe-{i}",
        "EquipmentId": "ETCH_1_001",
        "EquipmentType": "etch_chamber",
        "ProcessZone": "ETCH_1",
        "State": "PRODUCTIVE",
        "Seq": i + 1,
        "SampleCount": 50,
        "LateCount": 0,
        "ClosedBy": "window",
        "BuiltAt": _iso_now(),
        "PeriodStart": _iso_now(),
        "PeriodEnd": _iso_now(),
        "Signals": [{
            "SignalId": "temperature",
            "Unit": "C",
            "DataType": "float",
            "Last": {"Value": 25.0, "SourceTimestamp": _iso_now()},
            "Samples": [[j * 20, 25.0] for j in range(50)],
        }],
        "Late": [],
    }


def main() -> int:
    ap = argparse.ArgumentParser(description="Receiver REST load probe")
    ap.add_argument("--rate", type=float, default=20.0, help="reports/sec")
    ap.add_argument("--duration", type=float, default=10.0, help="seconds")
    ap.add_argument("--target", default="http://127.0.0.1:8081/api/v1/report/ETCH_1_001")
    ap.add_argument("--run-id", default="LOAD-PROBE")
    ap.add_argument("--timeout", type=float, default=10.0)
    args = ap.parse_args()

    interval = 1.0 / max(float(args.rate or 1), 0.1)
    total = int(float(args.duration or 1) * float(args.rate or 1))
    latencies: list[float] = []
    codes: dict = {}
    start = time.monotonic()
    errors = 0
    for i in range(max(total, 1)):
        payload = json.dumps(_body(i, args.run_id)).encode("utf-8")
        req = urllib.request.Request(
            args.target, data=payload,
            headers={"Content-Type": "application/json",
                     "X-Schema-Dialect": "fab_report_v1",
                     "X-Run-Id": args.run_id},
            method="POST")
        t0 = time.monotonic()
        try:
            with urllib.request.urlopen(req, timeout=args.timeout) as resp:
                codes[resp.status] = codes.get(resp.status, 0) + 1
        except urllib.error.HTTPError as exc:
            codes[exc.code] = codes.get(exc.code, 0) + 1
            errors += 1
        except Exception:
            codes[0] = codes.get(0, 0) + 1
            errors += 1
        latencies.append((time.monotonic() - t0) * 1000.0)
        # pace (account for time already spent in the request)
        target_t = start + (i + 1) * interval
        delay = target_t - time.monotonic()
        if delay > 0:
            time.sleep(delay)

    latencies.sort()
    def pct(p: float) -> float:
        if not latencies:
            return 0.0
        return latencies[min(len(latencies) - 1, int(p * len(latencies)))]

    elapsed = time.monotonic() - start
    print(f"sent={len(latencies)} elapsed={elapsed:.1f}s "
          f"achieved={len(latencies) / max(elapsed, 1e-9):.1f}/s")
    print(f"latency_ms p50={pct(0.5):.1f} p95={pct(0.95):.1f} "
          f"p99={pct(0.99):.1f} max={latencies[-1] if latencies else 0:.1f}")
    print(f"status codes: {codes} errors={errors}")
    return 0 if errors == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
