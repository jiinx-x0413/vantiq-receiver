"""CLI wrapper for evidence bundling (same code /run/end auto-runs)."""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.services.receiver2.collector import collect_run  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser(description="Bundle sim evidence into a run folder")
    ap.add_argument("run_id")
    ap.add_argument("--results", default="./results")
    args = ap.parse_args()
    out = collect_run(args.run_id, Path(args.results))
    print(out if out else "no evidence collected (run folder missing?)")
    return 0 if out else 1


if __name__ == "__main__":
    raise SystemExit(main())
