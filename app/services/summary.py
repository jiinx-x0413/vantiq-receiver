"""Receiver operational summary (boxed status table, relayserver parity).

Ported layout from vantiq-relayserver's composition summary so both
machines print the same glanceable box every interval:

    receiver summary [test1]
    SRC:kafka,mqtt,rest@<sender> -> DB:save -> OUT:sim@<host:port>
    kafka ■ | mqtt ㅁ | rest ㅁ | vantiq ㅁ
    in +N (total) | save Y(n) | load -(0) | sent +N (total) | drop +N (total)
    fail N | retry N | depth N | tps N.N | p95 N.Nms | anomaly N

Counter mapping (receiver forwarder/spool -> relayserver transport):
- in: received telemetry+event points enqueued (report samples expanded)
- sent: telemetry+event points acked by the sim (2xx)
- drop: dlq (poison/quarantine) + other-run + unroutable MQTT topics
- fail (interval delta): dlq this interval (terminal failures)
- retry (interval delta): sender POST retry attempts
- depth: spool pending rows + gateway ingress queue
- tps: sent delta / interval seconds
- p95: recent sim POST latencies (ForwardService rolling window)
- anomaly: judge events received (cumulative)
- save: DB rows written this interval (LoadManager flushed+pending);
  load stays -(0): the receiver DB layer is write-only logging and
  never reads back (see receiver2/db_backends.py).

This module is deliberately dependency-free (stdlib only, duck-typed
composition) so composition can import it without a cycle. The pure
functions (`format_status_table`, `build_summary`) are pinned by tests.
"""

from __future__ import annotations

import logging
import os
import time
from typing import Any, Dict, Optional, Tuple

log = logging.getLogger("receiver.summary")

PROTO_NAMES = ("kafka", "mqtt", "rest", "vantiq")


def compact_count(n: Any) -> str:
    """Short counter for the status table: 123 -> '123', 1500 -> '1.5K'."""
    try:
        v = int(n or 0)
    except (TypeError, ValueError):
        return "0"
    if v < 0:
        v = 0
    if v >= 1_000_000:
        return "%.2fM" % (v / 1_000_000.0)
    if v >= 1_000:
        return "%.1fK" % (v / 1_000.0)
    return str(v)


def _prev_n(prev: Optional[Dict[str, int]], key: str) -> int:
    """Baseline counter for interval math; missing baseline reads as 0."""
    if not prev:
        return 0
    try:
        v = int(prev.get(key, 0) or 0)
    except (TypeError, ValueError):
        return 0
    return v if v > 0 else 0


def format_status_table(route: Dict[str, str], vals: Dict[str, Any]) -> str:
    """Boxed ASCII status table. Pure function so tests pin the layout.

    route: {mode, src, db, out} strings. vals: counters, missing keys
    read as 0. Deltas (+N) cover the last interval; totals in parens
    cumulate. db save/load show Y(n)/- so one glance tells whether this
    interval touched the DB. The proto row shows which ingress
    protocols delivered at least one point *in that interval*
    (■ = seen this tick, ㅁ = nothing this tick). Leading blank line
    separates consecutive summaries; the whole box is one log record so
    lines from other threads never interleave it.
    """
    def _num(key: str) -> int:
        try:
            v = int(vals.get(key, 0) or 0)
        except (TypeError, ValueError):
            return 0
        return v if v > 0 else 0

    def _flt(key: str) -> float:
        try:
            return float(vals.get(key, 0.0) or 0.0)
        except (TypeError, ValueError):
            return 0.0

    save_n = _num("save_n")
    load_n = _num("load_n")

    def _delta(n: int) -> str:
        if abs(n) < 100000:
            return "+%d" % n
        return "+" + compact_count(n)

    row1 = ("in %s (%s) | save %s(%d) | load %s(%d) | sent %s (%s) | "
            "drop %s (%s)" % (
                _delta(_num("recv_delta")),
                compact_count(_num("recv_total")),
                "Y" if save_n > 0 else "-", save_n,
                "Y" if load_n > 0 else "-", load_n,
                _delta(_num("sent_delta")),
                compact_count(_num("sent_total")),
                _delta(_num("drop_delta")),
                compact_count(_num("drop_total"))))
    row2 = ("fail %d | retry %d | depth %d | tps %.1f | p95 %.1fms | "
            "anomaly %d" % (
                _num("failed"), _num("retried"), _num("depth"),
                _flt("tps"), _flt("p95"), _num("anomaly")))
    try:
        hits = set(vals.get("proto_hit") or [])
    except (TypeError, AttributeError):
        hits = set()
    row3 = " | ".join(
        "%s %s" % (name, "■" if name in hits else "ㅁ")
        for name in PROTO_NAMES)
    title = "receiver summary [%s]" % route.get("mode", "?")
    rline = "SRC:%s -> DB:%s -> OUT:%s" % (
        route.get("src", "?"), route.get("db", "?"),
        route.get("out", "?"))
    # Box fits the widest content line; never truncates a value cell.
    inner = max(74, len(title), len(rline), len(row1), len(row2),
                len(row3))

    def _bl(text: str) -> str:
        return "| " + text.ljust(inner) + " |"

    def _bb() -> str:
        return "+" + "-" * (inner + 2) + "+"

    return "\n".join(("", _bb(), _bl(title), _bl(rline), _bl(row3),
                       _bb(), _bl(row1), _bl(row2), _bb()))


def build_summary(snapshot: Dict[str, Any], prev: Optional[Dict[str, int]],
                  interval_s: float = 0.0,
                  ) -> Tuple[str, Dict[str, int], Dict[str, str],
                             Dict[str, Any]]:
    """Build the status table + next baseline + file row inputs.

    snapshot keys (missing read as 0; all cumulative except depth/p95):
    mode, src, out, db_enabled, recv_total, sent_total, drop_total,
    failed_total, retried_total, depth, p95, anomaly, save_total,
    load_total, proto_counts (lowercase cumulative per protocol).

    Returns (table_text, next_prev, route, vals). First tick (prev is
    None) reports zero deltas, mirroring relayserver. Never raises on
    bad snapshot values.
    """
    def _n(key: str) -> int:
        try:
            v = int(snapshot.get(key, 0) or 0)
        except (TypeError, ValueError):
            return 0
        return v if v > 0 else 0

    def _f(key: str) -> float:
        try:
            return float(snapshot.get(key, 0.0) or 0.0)
        except (TypeError, ValueError):
            return 0.0

    cur = {"sent": _n("sent_total"), "failed": _n("failed_total"),
           "retried": _n("retried_total"), "dropped": _n("drop_total"),
           "recv": _n("recv_total"), "save_n": _n("save_total"),
           "load_n": _n("load_total")}

    def _delta(key: str) -> int:
        if not prev:
            return 0
        diff = cur[key] - _prev_n(prev, key)
        return diff if diff > 0 else 0

    if snapshot.get("db_enabled"):
        interval_save = _n("save_total") - _prev_n(prev, "save_n")
        interval_load = _n("load_total") - _prev_n(prev, "load_n")
        if interval_save < 0:
            interval_save = 0
        if interval_load < 0:
            interval_load = 0
        if prev is None:
            interval_save = 0
            interval_load = 0
        db = "save" if interval_save > 0 else "-"
    else:
        interval_save = 0
        interval_load = 0
        db = "off"

    try:
        counts = dict(snapshot.get("proto_counts") or {})
    except (TypeError, AttributeError):
        counts = {}

    def _pdelta(name: str) -> int:
        if not prev:
            return 0
        try:
            diff = int(counts.get(name, 0) or 0) - _prev_n(
                prev, "proto_" + name)
        except (TypeError, ValueError):
            return 0
        return diff if diff > 0 else 0

    proto_hit = [name for name in PROTO_NAMES if _pdelta(name) > 0]
    sent_delta = _delta("sent")
    try:
        span = float(interval_s or 0.0)
    except (TypeError, ValueError):
        span = 0.0
    tps = (sent_delta / span) if span > 0 else 0.0

    route = {"mode": str(snapshot.get("mode") or "?"),
             "src": str(snapshot.get("src") or "?"),
             "db": db,
             "out": str(snapshot.get("out") or "?")}
    vals: Dict[str, Any] = {
        "recv_delta": _delta("recv"), "recv_total": cur["recv"],
        "save_n": interval_save, "load_n": interval_load,
        "sent_delta": sent_delta, "sent_total": cur["sent"],
        "drop_delta": _delta("dropped"), "drop_total": cur["dropped"],
        "failed": _delta("failed"), "retried": _delta("retried"),
        "depth": _n("depth"), "tps": tps, "p95": _f("p95"),
        "anomaly": _n("anomaly"), "proto_hit": proto_hit,
        "proto_kafka": _n_key(counts, "kafka"),
        "proto_mqtt": _n_key(counts, "mqtt"),
        "proto_rest": _n_key(counts, "rest"),
        "proto_vantiq": _n_key(counts, "vantiq")}
    nxt = dict(cur)
    nxt.update({key: vals[key] for key in
                ("proto_kafka", "proto_mqtt", "proto_rest",
                 "proto_vantiq")})
    return format_status_table(route, vals), nxt, route, vals


def _n_key(counts: Dict[str, Any], name: str) -> int:
    try:
        v = int(counts.get(name, 0) or 0)
    except (TypeError, ValueError):
        return 0
    return v if v > 0 else 0


def _host_of(value: Any, default: str = "?") -> str:
    """Host part of host[:port] or scheme://host[:port] values."""
    text = str(value or "").strip()
    if "://" in text:
        text = text.split("://", 1)[1]
    text = text.strip().strip("/")
    if not text:
        return default
    return text.split("/", 1)[0].split(":", 1)[0] or default


def _out_of(url: Any) -> str:
    """host[:port] of an ingest URL (port kept, path dropped)."""
    text = str(url or "").strip()
    if "://" in text:
        text = text.split("://", 1)[1]
    text = text.strip().strip("/")
    return text.split("/", 1)[0] or "?"


def _safe(fn, default=None):
    try:
        return fn()
    except Exception:
        return default


def snapshot_from_composition(comp: Any) -> Dict[str, Any]:
    """Gather cumulative counters from a ReceiverComposition (duck-typed).

    Every read is fail-open: a missing/broken source reads as 0 so one
    bad component can never blank the whole box. `comp` is only read,
    never mutated.
    """
    fwd = getattr(comp, "forwarder", None)
    stats = _safe(lambda: dict(fwd.stats()), {}) or {}
    counters = _safe(lambda: dict(fwd.snapshot_counters()), {}) or {}
    spool = stats.get("spool") or {}
    try:
        depth = sum(int(v or 0) for v in spool.values())
    except (TypeError, ValueError, AttributeError):
        depth = 0
    ingress_depth = _safe(
        lambda: int(getattr(comp, "gateway_ingress", None).queue_depth), 0)
    if ingress_depth:
        depth += int(ingress_depth)

    mqtt_dropped = 0
    lanes_stats = _safe(lambda: dict(comp.lanes_stats()), {}) or {}
    try:
        mqtt_dropped = int(lanes_stats.get("_mqtt_dropped_topic", 0) or 0)
    except (TypeError, ValueError):
        mqtt_dropped = 0

    def _db_saved_total() -> int:
        sink = getattr(comp, "db_sink", None)
        if sink is None:
            return 0
        saved = _safe(lambda: sink.saved_total(), None)
        if saved is not None:
            return int(saved or 0)
        lm = getattr(sink, "_lm", None)
        return int(getattr(lm, "flushed_rows", 0) or 0) + int(
            getattr(lm, "_pending_rows", 0) or 0)

    test = _safe(lambda: int(comp.lanes.test), None)
    run_id = str(_safe(lambda: comp.control.run_id, "") or "")
    sender = _host_of(os.getenv("SENDER", "192.168.0.169"))
    edge = _host_of(os.getenv("EDGE", "192.168.0.150"))
    if test == 1:
        mode = "test1"
        src = "kafka,mqtt,rest@%s" % sender
    elif test == 2:
        mode = "test2"
        src = "kafka,mqtt,rest@%s" % edge
    else:
        mode = "run:%s" % run_id if run_id else "receive"
        src = ("kafka,mqtt,rest@%s" % sender if sender == edge
               else "kafka,mqtt,rest@%s|%s" % (sender, edge))
    ingest_url = (str(getattr(comp, "ingest_url", "") or "")
                  or os.getenv("PRODUCT_INGEST_URL", "")
                  or os.getenv("OMNIVERSE_INGEST_URL", "")
                  or "http://127.0.0.1:3000/api/ingest")

    proto_raw = counters.get("received_by_protocol") or {}
    proto_counts = {
        "kafka": _n_key(proto_raw, "Kafka") if "Kafka" in proto_raw
        else _n_key(proto_raw, "kafka"),
        "mqtt": _n_key(proto_raw, "MQTT") if "MQTT" in proto_raw
        else _n_key(proto_raw, "mqtt"),
        "rest": _n_key(proto_raw, "REST") if "REST" in proto_raw
        else _n_key(proto_raw, "rest"),
        "vantiq": 0,
    }
    p95 = _safe(lambda: float(fwd.p95_latency_ms()), 0.0) or 0.0
    return {
        "mode": mode,
        "src": src,
        "out": "sim@%s" % _out_of(ingest_url),
        "db_enabled": getattr(comp, "db_sink", None) is not None,
        "recv_total": int(stats.get("received_telemetry", 0) or 0)
        + int(stats.get("received_events", 0) or 0),
        "sent_total": int(stats.get("sent_telemetry", 0) or 0)
        + int(stats.get("sent_events", 0) or 0),
        "drop_total": int(stats.get("dlq", 0) or 0)
        + int(counters.get("other_run", 0) or 0) + mqtt_dropped,
        "failed_total": int(stats.get("dlq", 0) or 0),
        "retried_total": int(stats.get("retries", 0) or 0),
        "depth": depth,
        "p95": float(p95),
        "anomaly": int(stats.get("received_events", 0) or 0),
        "save_total": _db_saved_total(),
        "load_total": 0,
        "proto_counts": proto_counts,
    }


class SummaryLogger:
    """Stateful ticker: diffs successive snapshots, logs one box per tick."""

    def __init__(self, interval_s: float = 5.0) -> None:
        try:
            configured = 5.0 if interval_s is None else float(interval_s)
        except (TypeError, ValueError):
            configured = 5.0
        # Floor keeps a misconfigured 0 from busy-looping the log.
        self.interval_s = max(0.05, configured)
        self._prev: Optional[Dict[str, int]] = None
        self._last_tick: Optional[float] = None

    def tick(self, comp: Any) -> str:
        """Snapshot `comp`, log the boxed summary, return the text."""
        now = time.monotonic()
        if self._last_tick is None:
            interval = self.interval_s
        else:
            interval = max(0.0, now - self._last_tick)
        self._last_tick = now
        snapshot = snapshot_from_composition(comp)
        table, self._prev, _route, _vals = build_summary(
            snapshot, self._prev, interval_s=interval)
        log.info(table)
        return table
