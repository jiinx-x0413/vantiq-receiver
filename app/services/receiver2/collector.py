"""Evidence bundling: fold sim-side records into the receiver run folder.

After /run/end, copies the sim measurement session(s) overlapping the
run window, sim_events.jsonl (window-sliced when possible), and the
sim diag logs into ``<results>/<RunId>/evidence/`` with a manifest.
Best-effort and fail-open: a missing sim tree never blocks the run.

Sim root discovery (first hit wins):
  1. SIM_RESULTS_DIR env (the sim repo's results/ directory)
  2. ../vantiq-isaacsim/vantiq-isaacsim/results relative to receiver root
  3. ../vantiq-isaacsim/results
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
import shutil
import socket
import threading
from datetime import datetime, timezone
from pathlib import Path

log = logging.getLogger("receiver.collector")

_LOCK = threading.Lock()


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime(
        "%Y-%m-%dT%H:%M:%S.") + f"{datetime.now(timezone.utc).microsecond // 1000:03d}Z"


def _parse_iso(text) -> float | None:
    try:
        dt = datetime.fromisoformat(str(text).replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp()
    except Exception:
        return None


def _sim_results_root() -> Path | None:
    env = str(os.getenv("SIM_RESULTS_DIR", "") or "").strip()
    if env:
        p = Path(env)
        return p if p.is_dir() else None
    repo = Path(__file__).resolve().parents[3]
    for cand in (repo.parent / "vantiq-isaacsim" / "vantiq-isaacsim"
                 / "results",
                 repo.parent / "vantiq-isaacsim" / "results"):
        if cand.is_dir():
            return cand
    return None


def _file_entry(path: Path) -> dict:
    try:
        h = hashlib.sha256()
        with open(path, "rb") as fh:
            for chunk in iter(lambda: fh.read(1 << 20), b""):
                h.update(chunk)
        return {"path": str(path), "bytes": path.stat().st_size,
                "sha256": h.hexdigest()}
    except Exception:
        return {"path": str(path), "bytes": 0, "sha256": ""}


def _copy_tail(src: Path, dst: Path, cap: int = 5_000_000) -> None:
    size = src.stat().st_size
    with open(src, "rb") as fin, open(dst, "wb") as fout:
        if size > cap:
            fin.seek(size - cap)
            fin.readline()  # drop partial first line
        shutil.copyfileobj(fin, fout, 1024 * 1024)


def _window_from_run(run_dir: Path) -> tuple[float | None, float | None]:
    try:
        doc = json.loads((run_dir / "run.json").read_text(encoding="utf-8"))
    except Exception:
        return None, None
    return _parse_iso(doc.get("T0")), _parse_iso(doc.get("TEnd"))


def _session_dirs(sim_root: Path) -> list[Path]:
    out: list[Path] = []
    if not sim_root.is_dir():
        return out
    for sess in sim_root.glob("*/*/sim/*"):
        if sess.is_dir():
            out.append(sess)
    return sorted(out, key=lambda p: p.stat().st_mtime)


def _overlaps(path: Path, t0: float | None, t1: float | None) -> bool:
    try:
        mt = path.stat().st_mtime
    except Exception:
        return False
    if t0 is not None and mt < t0:
        return False
    if t1 is not None and mt > t1 + 300:  # 5min grace after TEnd
        return False
    return True


def _redacted_env(receiver_root: Path) -> dict:
    out: dict = {}
    env_path = receiver_root / ".env"
    try:
        for line in env_path.read_text(encoding="utf-8", errors="replace").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            key = key.strip()
            upper = key.upper()
            if any(s in upper for s in ("TOKEN", "PASSWORD", "SECRET")):
                out[key] = "<redacted>" if value.strip() else ""
            else:
                out[key] = value.strip()
    except Exception:
        pass
    return out


def collect_run(run_id: str, results_root: Path) -> Path | None:
    """Bundle sim evidence for one run. Returns evidence dir or None."""
    run_id = str(run_id or "").strip()
    if not run_id:
        return None
    with _LOCK:
        run_dir = Path(results_root) / run_id
        if not run_dir.is_dir():
            return None
        sim_root = _sim_results_root()
        evidence = run_dir / "evidence"
        evidence.mkdir(parents=True, exist_ok=True)
        manifest: dict = {
            "run_id": run_id,
            "collected_at": _now_iso(),
            "host": socket.gethostname(),
            "sim_results_root": str(sim_root) if sim_root else None,
            "files": [],
            "notes": [],
        }
        t0, t1 = _window_from_run(run_dir)
        manifest["window"] = {"T0": t0, "TEnd": t1}
        try:
            manifest["receiver_settings"] = _redacted_env(
                Path(__file__).resolve().parents[3])
        except Exception:
            manifest["receiver_settings"] = {}
        copied: list[Path] = []

        if sim_root is not None:
            sessions = [s for s in _session_dirs(sim_root)
                        if _overlaps(s, t0, t1)]
            if not sessions:
                sessions = _session_dirs(sim_root)[-1:]
                manifest["notes"].append(
                    "no session overlapped the run window; copied latest")
            for sess in sessions:
                dest = evidence / "sim" / sess.name
                dest.mkdir(parents=True, exist_ok=True)
                for f in sorted(sess.glob("*.jsonl")):
                    try:
                        shutil.copy2(f, dest / f.name)
                        copied.append(dest / f.name)
                    except Exception as exc:
                        manifest["notes"].append(f"copy failed {f}: {exc}")
            # sim_events.jsonl: slice to window by detected_at when possible
            src_events = sim_root / "sim_events.jsonl"
            if src_events.is_file() and src_events.stat().st_size:
                dst_events = evidence / "sim" / "sim_events.jsonl"
                kept = 0
                total = 0
                try:
                    with open(src_events, encoding="utf-8",
                              errors="replace") as fin, \
                            open(dst_events, "w", encoding="utf-8") as fout:
                        for line in fin:
                            total += 1
                            keep = True
                            if t0 is not None or t1 is not None:
                                try:
                                    doc = json.loads(line)
                                    ts = _parse_iso(
                                        doc.get("detected_at_utc")
                                        or doc.get("source_timestamp_utc"))
                                    if ts is not None:
                                        keep = ((t0 is None or ts >= t0)
                                                and (t1 is None
                                                     or ts <= t1 + 300))
                                except Exception:
                                    keep = True
                            if keep:
                                fout.write(line if line.endswith("\n")
                                           else line + "\n")
                                kept += 1
                    copied.append(dst_events)
                    manifest["notes"].append(
                        f"sim_events.jsonl sliced {kept}/{total} lines")
                except Exception as exc:
                    manifest["notes"].append(f"sim_events copy failed: {exc}")
            # diag / tripwire logs live at the sim repo root (parent of results)
            for name in ("vantiq_diag.log", "vantiq_slow.log",
                         "vantiq_backpressure.log"):
                src_log = sim_root.parent / name
                if src_log.is_file() and src_log.stat().st_size:
                    dst_log = evidence / "sim" / name
                    try:
                        _copy_tail(src_log, dst_log)
                        copied.append(dst_log)
                        manifest["notes"].append(
                            f"{name} copied as tail (<=5MB)")
                    except Exception as exc:
                        manifest["notes"].append(f"{name} copy failed: {exc}")
        else:
            manifest["notes"].append("sim results root not found")

        # receiver console log (run.bat appends here)
        recv_root = Path(__file__).resolve().parents[3]
        console = recv_root / "results" / "receiver.log"
        if console.is_file() and console.stat().st_size:
            try:
                _copy_tail(console, evidence / "receiver.log")
                copied.append(evidence / "receiver.log")
            except Exception:
                pass

        manifest["files"] = [_file_entry(p) for p in copied if p.is_file()]
        try:
            (evidence / "manifest.json").write_text(
                json.dumps(manifest, ensure_ascii=False, indent=2),
                encoding="utf-8")
        except Exception as exc:
            log.warning("evidence manifest write failed: %s", exc)
            return None
        log.info("evidence collected for run %s -> %s (%d files)",
                 run_id, evidence, len(manifest["files"]))
        return evidence
