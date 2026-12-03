"""Verify the save -> load -> forward path against the live server + DB.

Usage (PowerShell, same shell where POSTGRES_* env vars are set):
    .venv\\Scripts\\python.exe tools\\verify_pg_path.py [base_url]

Compares the points Relay actually forwarded (GET /api/telemetry/latest)
with what is stored in PostgreSQL for the same batch_ids. If the seam
forwarded anything that was NOT read back from the DB, message_ids will
not match and this script reports it.

Exit code 0 = all forwarded sample points trace to DB rows.
Exit code 1 = mismatch / dropped batches detected.
Exit code 2 = environment problem (DB unreachable, server down, no data yet).
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
import urllib.request


def _get_json(url: str) -> dict | list:
    with urllib.request.urlopen(url, timeout=10) as resp:
        return json.loads(resp.read().decode("utf-8"))


async def _db_batches() -> tuple[list[dict], dict]:
    import asyncpg  # noqa: PLC0415  (only needed for live verification)

    from app.services.postgres.config.config_loader import ConfigLoader

    cfg = ConfigLoader.load()
    password = os.environ.get(cfg.connection.password_env, "")
    dsn = (
        f"postgresql://{cfg.connection.username}:{password}"
        f"@{cfg.connection.host}:{cfg.connection.port}"
        f"/{cfg.connection.database}?sslmode={cfg.connection.sslmode}"
    )
    conn = await asyncpg.connect(dsn, timeout=10)
    try:
        batches = await conn.fetch(
            "SELECT batch_id, count(*) AS n FROM telemetry.points "
            "GROUP BY batch_id ORDER BY batch_id DESC LIMIT 5"
        )
        latest = batches[0]["batch_id"] if batches else None
        rows = []
        if latest is not None:
            rows = await conn.fetch(
                "SELECT batch_index, message_id, payload "
                "FROM telemetry.points WHERE batch_id=$1 "
                "ORDER BY batch_index ASC LIMIT 1000",
                latest,
            )
        return [dict(b) for b in batches], {
            "batch_id": latest,
            "rows": [dict(r) for r in rows],
        }
    finally:
        await conn.close()


def main() -> int:
    base = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8080"
    try:
        batches, latest = asyncio.run(_db_batches())
    except Exception as exc:  # noqa: BLE001 - report, don't trace
        print(f"DB unreachable: {exc}")
        return 2
    if not batches:
        print("DB has no batches yet (telemetry.points is empty).")
        return 2
    print(f"recent batches: {[(b['batch_id'], b['n']) for b in batches]}")
    try:
        latest_points = _get_json(f"{base}/api/telemetry/latest?limit=1000")
        health = _get_json(f"{base}/health")
    except Exception as exc:  # noqa: BLE001 - report, don't trace
        print(f"server unreachable at {base}: {exc}")
        return 2
    db_ids = {r["message_id"] for r in latest["rows"]}
    forwarded = latest_points if isinstance(latest_points, list) else []
    mismatched = [p.get("message_id") for p in forwarded
                  if p.get("message_id") not in db_ids]
    # The /latest buffer holds the newest forwarded points; the newest
    # batch in this sample should dominate it.
    newest_share = (sum(1 for p in forwarded
                        if p.get("message_id") in db_ids)
                    / max(1, len(forwarded)))
    print(f"latest batch in DB: {latest['batch_id']} "
          f"({len(latest['rows'])} rows sampled)")
    print(f"forwarded sample: {len(forwarded)} points, "
          f"{newest_share:.0%} traceable to stored rows")
    print(f"postgres health: {health.get('postgres')}")
    if mismatched:
        print(f"NOT IN DB (forwarded without stored row): {mismatched[:10]}")
        return 1
    if health.get("postgres", {}).get("status") not in ("enabled", "disabled"):
        print("postgres health is not healthy; failing closed is expected.")
        return 1
    print("OK: every sampled forwarded point traces to a stored DB row.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
