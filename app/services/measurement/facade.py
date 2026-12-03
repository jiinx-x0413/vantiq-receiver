"""Measurement facade: the only public surface. Never blocks, never raises."""

from __future__ import annotations

import tempfile
import threading
import time

from ._context import CorrelationContext
from ._histogram import LatencyHistogram
from ._schema import SCHEMA_VERSION, should_sample, to_utc_str
from ._writer import AsyncJsonlWriter

_KNOWN_SEND = ("sent", "retry", "retry_after", "dropped", "DROP",
               "split")


class MeasurementFacade:
    """Deep module: callers pass domain values. The facade adds time and IDs."""

    def __init__(self, enabled: bool = True, out_dir: str | None = None) -> None:
        self._enabled = bool(enabled)
        self._default_out_dir = out_dir
        self._lock = threading.Lock()
        self._ctx = CorrelationContext()
        self._project = "unknown"
        self._host = "unknown"
        self._counters: dict = {}
        self._histograms: dict = {}
        self._writer: AsyncJsonlWriter | None = None
        self._tmpdir = None
        self._dropped_internal = 0
        self._shutdown_manifest: dict | None = None
        self._initialized = False
        self._last_agg_mono_ns = 0
        self._init_mono_ns = 0
        # Contract §5 trace detail ratio. Default 1:100; ratio=1 keeps
        # everything (join/debug only). Wired via initialize(); the
        # should_sample gate below is the only trace filter.
        self._sample_ratio = 100
        # Distinct-equipment set for mapping accuracy (capped, exact
        # until the cap, then truncated flag instead of growth).
        self._equipment_seen: set | None = None
        self._equipment_seen_cap = 200000
        self._equipment_seen_truncated = 0

    # -- lifecycle ------------------------------------------------------
    def initialize(
        self,
        *,
        project: str,
        host_id: str,
        out_dir: str | None = None,
        queue_depth: int = 65536,
        sample_budget: int = 128,
        enabled: bool | None = None,
        sample_ratio: int = 100,
    ) -> None:
        try:
            if enabled is not None:
                if self._writer is not None and not enabled:
                    try:
                        self._writer.stop(drain=True)
                    except Exception:
                        pass
                    self._writer = None
                self._enabled = bool(enabled)
            try:
                ratio = int(sample_ratio)
            except (TypeError, ValueError):
                ratio = 100
            with self._lock:
                self._sample_ratio = max(1, ratio)
                self._project = str(project)
                self._host = str(host_id)
                self._counters = {}
                self._histograms = {}
                self._dropped_internal = 0
                self._equipment_seen = None
                self._equipment_seen_truncated = 0
                self._shutdown_manifest = None
                # Keep 0 so the first maybe_agg() always offers (existing
                # gate contract); _init_mono_ns anchors its window_s.
                self._last_agg_mono_ns = 0
                self._init_mono_ns = time.monotonic_ns()
                self._ctx = CorrelationContext()
                if self._ctx.clock_uncertainty_ms is None:
                    try:
                        from app.services.measurement.ntp import (
                            uncertainty_from_probe)

                        bound = uncertainty_from_probe()
                        if bound is not None:
                            self._ctx.clock_uncertainty_ms = bound
                    except Exception:
                        pass
                self._sample_budget = max(1, int(sample_budget))
                root = out_dir or self._default_out_dir
                if root is None:
                    self._tmpdir = tempfile.TemporaryDirectory(
                        prefix="measure-"
                    )
                    self._root = self._tmpdir.name
                else:
                    self._root = str(root)
                if self._enabled:
                    subdir = self._run_dir()
                    self._writer = AsyncJsonlWriter(
                        subdir, queue_depth=queue_depth
                    )
                    self._writer.start()
                else:
                    self._writer = None
                self._initialized = True
        except Exception:
            self._dropped_internal += 1

    def _run_dir(self) -> str:
        import os

        def _seg(text: str, fallback: str) -> str:
            clean = "".join(
                ch for ch in str(text) if ch.isalnum() or ch in ("-", "_")
            ).strip()
            return clean or fallback

        return os.path.join(
            self._root,
            _seg(self._ctx.experiment_id, "exp"),
            _seg(self._project, "project"),
            _seg(self._host, "host"),
            _seg(self._ctx.process_session_id, "session"),
        )

    @property
    def enabled(self) -> bool:
        return self._enabled

    # -- experiment -----------------------------------------------------
    def start_experiment(
        self,
        *,
        campaign: str | None = None,
        case: str | None = None,
        trial: str | None = None,
        local_exp: str | None = None,
    ) -> str:
        try:
            with self._lock:
                exp = self._ctx.start_experiment(campaign, case, trial, local_exp)
            self._emit_marker("experiment_start", "")
            return exp
        except Exception:
            self._note_internal_drop()
            return self._ctx.experiment_id

    def synchronize_experiment(self, handshake: dict) -> str:
        try:
            with self._lock:
                exp = self._ctx.synchronize(handshake)
            self._emit_marker("experiment_handshake", "")
            return exp
        except Exception:
            self._note_internal_drop()
            return self._ctx.experiment_id

    def get_context(self) -> dict:
        try:
            with self._lock:
                return dict(self._ctx.snapshot_ids())
        except Exception:
            return {}

    def handshake(self) -> dict:
        """Outbound handshake payload for the experiment join.

        ver.3 4-4 fields: protocol_version, project_name,
        process_session_id, local_experiment_id, process_started_at_utc,
        clock_uncertainty_ms, host_id. Unknown fields are ignored by
        older receivers (fail-open).
        """
        try:
            with self._lock:
                payload = dict(self._ctx.handshake())
                try:
                    payload["project_name"] = str(self._project or "")
                except Exception:
                    pass
                try:
                    payload["host_id"] = str(self._host or "")
                except Exception:
                    pass
                return payload
        except Exception:
            return {"protocol_version": "1.0"}

    # -- record ---------------------------------------------------------
    def record_receive(
        self, *, message_id=None, event_time=None, bytes_in=None,
        equipment_id=None, signal_id=None, sequence=None,
        equipment_type=None, protocol=None,
    ) -> None:
        if not self._enabled:
            return
        try:
            mid = CorrelationContext.normalize_message_id(message_id)
            if bytes_in is None:
                nbytes = None
            else:
                try:
                    nbytes = max(0, int(bytes_in))
                except (TypeError, ValueError):
                    nbytes = None
            try:
                seq = int(sequence) if sequence is not None else None
            except (TypeError, ValueError):
                seq = None
            with self._lock:
                self._counters["received"] = self._counters.get("received", 0) + 1
            if not should_sample(mid, self._sample_ratio):
                return
            # Expensive formatting only for sampled rows: 99% skip it.
            evt = to_utc_str(event_time)
            ids = self._ctx.snapshot_ids()
            proto = str(protocol).strip().lower() if protocol else None
            if proto not in ("kafka", "mqtt", "rest", "vantiq", "mock"):
                proto = proto or None
            self._offer(
                "trace",
                {
                    "kind": "receive",
                    "protocol": proto,
                    "message_id": mid,
                    "equipment_id": (str(equipment_id)[:64]
                                     if equipment_id else None),
                    "equipment_type": (str(equipment_type)[:64]
                                       if equipment_type else None),
                    "signal_id": (str(signal_id)[:64]
                                  if signal_id else None),
                    "event_time": evt,
                    "sequence": seq,
                    "bytes_in": nbytes,
                    "mono_ns": time.monotonic_ns(),
                    # C-3 groundwork: receive-side UTC so a later
                    # message_latency join has a relay-side anchor.
                    # Additive; every existing field is unchanged.
                    "utc": CorrelationContext.utc_now(),
                    **ids,
                },
            )
        except Exception:
            self._note_internal_drop()

    def record_processing(
        self, *, message_id=None, stage: str = "", sojourn_s=None
    ) -> None:
        if not self._enabled:
            return
        try:
            with self._lock:
                key = f"stage_{stage or 'unknown'}"
                self._counters[key] = self._counters.get(key, 0) + 1
        except Exception:
            self._note_internal_drop()

    def record_send(
        self,
        agg=None,
        *,
        sent: int = 0,
        failed: int = 0,
        retried: int = 0,
        dead_lettered: int = 0,
        outcome: str = "sent",
        backend_route: str | None = None,
        batch_id: str | None = None,
        utc: str | None = None,
        mono_ns: int | None = None,
    ) -> None:
        if not self._enabled:
            return
        try:
            sent = self._clamp(sent)
            failed = self._clamp(failed)
            retried = self._clamp(retried)
            dead_lettered = self._clamp(dead_lettered)
            if outcome not in _KNOWN_SEND:
                outcome = "dropped" if (sent or failed or retried) else "sent"
            with self._lock:
                if outcome == "sent":
                    self._counters["sent"] = self._counters.get("sent", 0) + sent
                elif outcome in ("retry", "retry_after"):
                    self._counters["retried"] = (
                        self._counters.get("retried", 0) + (retried or sent)
                    )
                else:
                    self._counters["failed"] = (
                        self._counters.get("failed", 0) + (failed or sent)
                    )
                if dead_lettered:
                    self._counters["dead_lettered"] = (
                        self._counters.get("dead_lettered", 0)
                        + dead_lettered
                    )
                ids = self._ctx.snapshot_ids()
            self._offer(
                "trace",
                {
                    "kind": "send_batch",
                    "batch_id": str(batch_id)[:128]
                    if batch_id
                    else None,
                    "sent": sent,
                    "failed": failed,
                    "retried": retried,
                    "dead_lettered": dead_lettered,
                    "outcome": outcome,
                    "mono_ns": mono_ns
                    if isinstance(mono_ns, int) and not isinstance(mono_ns, bool)
                    else time.monotonic_ns(),
                    "utc": utc
                    if isinstance(utc, str) and utc
                    else CorrelationContext.utc_now(),
                    **ids,
                },
            )
        except Exception:
            self._note_internal_drop()

    def record_summary(self, *, route=None, vals=None,
                       interval_s: float = 0.0) -> None:
        """Mirror one terminal status table into trace.jsonl.

        Same numbers as _format_status_table shows: per-interval deltas
        plus cumulative totals, so anything seen on screen is verifiable
        in files. Totals reuse the existing counter names (received,
        sent); interval deltas and gauges carry explicit suffixes.
        Never raises.
        """
        if not self._enabled:
            return
        try:
            route = route if isinstance(route, dict) else {}
            vals = vals if isinstance(vals, dict) else {}

            def _i(key: str, default: int = 0) -> int:
                try:
                    v = int(vals.get(key, default) or 0)
                except (TypeError, ValueError):
                    return default
                return v if v > 0 else 0

            def _f(key: str, default: float = 0.0) -> float:
                try:
                    return float(vals.get(key, default) or 0.0)
                except (TypeError, ValueError):
                    return default

            try:
                span = float(interval_s or 0.0)
            except (TypeError, ValueError):
                span = 0.0
            if span < 0:
                span = 0.0
            ids = self._ctx.snapshot_ids()
            try:
                _hit = [str(x) for x in (route.get("proto_hit") or [])]
            except (TypeError, AttributeError):
                _hit = []
            _hit = [x for x in ("kafka", "mqtt", "rest", "vantiq")
                    if x in _hit]
            self._offer(
                "trace",
                {
                    "kind": "summary",
                    "protocol": str(route.get("protocol", "?") or "?"),
                    "proto_hit": _hit,
                    "mode": str(route.get("mode", "?")),
                    "src": str(route.get("src", "?")),
                    "db": str(route.get("db", "?")),
                    "out": str(route.get("out", "?")),
                    "interval_s": span,
                    "in_delta": _i("recv_delta"),
                    "in_total": _i("recv_total"),
                    "received": _i("recv_total"),
                    "save_n": _i("save_n"),
                    "load_n": _i("load_n"),
                    "sent_delta": _i("sent_delta"),
                    "sent": _i("sent_total"),
                    "drop_delta": _i("drop_delta"),
                    "drop_total": _i("drop_total"),
                    "fail_delta": _i("failed"),
                    "retry_delta": _i("retried"),
                    "depth": _i("depth"),
                    "tps": _f("tps"),
                    "p95_ms": _f("p95"),
                    "anomaly": _i("anomaly"),
                    "mono_ns": time.monotonic_ns(),
                    "utc": CorrelationContext.utc_now(),
                    **ids,
                },
            )
        except Exception:
            self._note_internal_drop()

    def record_event(
        self,
        *,
        product_type: str | None = None,
        count: int = 0,
        outcome: str = "",
        retry_after_s=None,
    ) -> None:
        if not self._enabled:
            return
        try:
            count = self._clamp(count)
            accepted = str(outcome).startswith("accepted")
            with self._lock:
                if accepted:
                    self._counters["events_accepted"] = (
                        self._counters.get("events_accepted", 0) + count
                    )
                else:
                    self._counters["events_rejected"] = (
                        self._counters.get("events_rejected", 0) + count
                    )
        except Exception:
            self._note_internal_drop()

    def record_change(
        self, *, prim_path: str = "", op: str = "", before=None, after=None
    ) -> None:
        if not self._enabled:
            return
        try:
            with self._lock:
                self._counters["changes"] = self._counters.get("changes", 0) + 1
                self._offer_locked(
                    "change",
                    {
                        "kind": "change",
                        "prim_path": str(prim_path)[:256],
                        "op": str(op)[:64],
                        "mono_ns": time.monotonic_ns(),
                    },
                )
        except Exception:
            self._note_internal_drop()

    def record_reject(
        self, *, reason: str = "", sample_ids=None, count: int = 1
    ) -> None:
        if not self._enabled:
            return
        try:
            clean = "".join(
                ch for ch in str(reason).lower() if ch.isalnum() or ch == "_"
            ) or "unknown"
            samples = list(sample_ids or [])[:8]
            with self._lock:
                key = f"reject_{clean}"
                self._counters[key] = self._counters.get(key, 0) + self._clamp(
                    count
                )
                self._offer_locked(
                    "reject",
                    {
                        "kind": "reject",
                        "reason": clean,
                        "sample_ids": [str(s) for s in samples],
                        "mono_ns": time.monotonic_ns(),
                    },
                )
        except Exception:
            self._note_internal_drop()

    def record_equipment_seen(self, equipment_id=None) -> None:
        """Distinct equipment ids seen (mapping-accuracy denominator).

        Capped set (200k like dedup); over-cap sets the truncated flag
        instead of growing. Never raises.
        """
        if not self._enabled:
            return
        try:
            eid = str(equipment_id).strip() if equipment_id else ""
            if not eid:
                return
            with self._lock:
                seen = self._equipment_seen
                if seen is None:
                    seen = set()
                    self._equipment_seen = seen
                if eid not in seen:
                    if len(seen) >= self._equipment_seen_cap:
                        self._equipment_seen_truncated = 1
                        return
                    seen.add(eid)
                self._counters["equipment_seen_distinct"] = len(seen)
        except Exception:
            self._note_internal_drop()

    def record_required(self, role: str = "", count: int = 1) -> None:
        """Required-signal delivered/applied counts (catalog-gated).

        ``role`` is "delivered" (relay out) or "applied" (sim merge);
        anything else folds into "other". Counter-only.
        """
        if not self._enabled:
            return
        try:
            role = str(role or "").lower()
            if role not in ("delivered", "applied"):
                role = "other"
            n = self._clamp(count)
            with self._lock:
                key = f"required_{role}"
                self._counters[key] = self._counters.get(key, 0) + n
        except Exception:
            self._note_internal_drop()

    def record_filter(self, reason: str = "", count: int = 1) -> None:
        """Intentionally filtered points (quarantine, dedup, coalesce).

        Counter-only (no trace rows): filtered volume is a rate input,
        not a join key. Reasons are a closed vocabulary; anything else
        folds into "other" so counter keys stay bounded.
        """
        if not self._enabled:
            return
        try:
            text = str(reason or "").lower()
            clean = "".join(
                ch for ch in text if ch.isalnum() or ch == "-")
            if clean not in ("orphan-equipment", "unknown-signal",
                             "ambiguous-signal", "dedup", "coalesced",
                             "stale"):
                clean = "other"
            n = self._clamp(count)
            with self._lock:
                self._counters["filtered"] = \
                    self._counters.get("filtered", 0) + n
                key = f"filtered_{clean}"
                self._counters[key] = self._counters.get(key, 0) + n
        except Exception:
            self._note_internal_drop()

    def record_stage(
        self, *, stage: str = "", drained: int = 0, merged: int = 0, **kwargs
    ) -> None:
        if not self._enabled:
            return
        try:
            drained = self._clamp(drained)
            merged = self._clamp(merged)
            with self._lock:
                self._counters["tick_drained"] = (
                    self._counters.get("tick_drained", 0) + drained
                )
                self._counters["tick_merged"] = (
                    self._counters.get("tick_merged", 0) + merged
                )
                ids = self._ctx.snapshot_ids()
            seq = kwargs.get("seq")
            try:
                seq = int(seq) if seq is not None else None
            except (TypeError, ValueError):
                seq = None
            self._offer(
                "trace",
                {
                    "kind": "tick",
                    "drained": drained,
                    "merged": merged,
                    "seq": seq,
                    "mono_ns": time.monotonic_ns(),
                    "utc": CorrelationContext.utc_now(),
                    **ids,
                },
            )
        except Exception:
            self._note_internal_drop()

    def record_ingest_batch(
        self,
        *,
        batch_id: str = "",
        accepted: int = 0,
        duplicated: int = 0,
        stale: int = 0,
        dropped: int = 0,
        depth: int = -1,
        outcome: str = "accepted_202",
        retry_after_s=None,
    ) -> None:
        """Per-batch receipt, always persisted. Batch rate is low."""
        if not self._enabled:
            return
        try:
            accepted = self._clamp(accepted)
            with self._lock:
                if str(outcome).startswith("accepted"):
                    self._counters["events_accepted"] = (
                        self._counters.get("events_accepted", 0) + accepted
                    )
                else:
                    self._counters["events_rejected"] = (
                        self._counters.get("events_rejected", 0) + accepted
                    )
                ids = self._ctx.snapshot_ids()
            self._offer(
                "trace",
                {
                    "kind": "ingest_batch",
                    "batch_id": str(batch_id)[:128],
                    "accepted": accepted,
                    "duplicated": self._clamp(duplicated),
                    "stale": self._clamp(stale),
                    "dropped": self._clamp(dropped),
                    "queued_depth": int(depth),
                    "outcome": str(outcome)[:32],
                    "mono_ns": time.monotonic_ns(),
                    "utc": CorrelationContext.utc_now(),
                    **ids,
                },
            )
        except Exception:
            self._note_internal_drop()

    def record_message(
        self, *, message_id=None, equipment_id=None, signal_id=None,
        event_time=None, sequence=None, protocol=None,
    ) -> None:
        """Per-message arrival trace. Keeps every record by default."""
        if not self._enabled:
            return
        try:
            mid = CorrelationContext.normalize_message_id(message_id)
            if not should_sample(mid, self._sample_ratio):
                return
            evt = to_utc_str(event_time)
            try:
                seq = int(sequence) if sequence is not None else None
            except (TypeError, ValueError):
                seq = None
            proto = str(protocol).strip().lower() if protocol else None
            if proto not in ("kafka", "mqtt", "rest", "vantiq", "mock"):
                proto = proto or None
            with self._lock:
                ids = self._ctx.snapshot_ids()
            self._offer(
                "trace",
                {
                    "kind": "receive",
                    "protocol": proto,
                    "message_id": mid,
                    "equipment_id": (
                        str(equipment_id)[:64] if equipment_id else None
                    ),
                    "signal_id": str(signal_id)[:64] if signal_id else None,
                    "event_time": evt,
                    "sequence": seq,
                    "mono_ns": time.monotonic_ns(),
                    "utc": CorrelationContext.utc_now(),
                    **ids,
                },
            )
        except Exception:
            self._note_internal_drop()

    def record_tick(self, *, seq=None, drained: int = 0, merged: int = 0,
                      **kwargs) -> None:
        """Tick applied summary. Alias over record_stage for the Kit path."""
        self.record_stage(stage="tick_drain", drained=drained, merged=merged,
                          seq=seq, **kwargs)

    def record_marker(self, *, name: str = "", detail: str = "") -> None:
        if not self._enabled:
            return
        try:
            self._emit_marker(name, detail)
        except Exception:
            self._note_internal_drop()

    def record_latency(self, *, stage: str = "", seconds: float = 0.0,
                       protocol: str | None = None,
                       batch_id: str | None = None, count: int = 0,
                       sample_key: str | None = None) -> None:
        """One stage-latency observation: histogram always, trace sampled.

        Histograms stay full-fidelity (every call observes). The trace
        record is offered always for batch-level calls (sample_key None)
        and deterministically sampled per sample_key for per-message calls,
        mirroring receive-event sampling. Never raises.
        """
        if not self._enabled:
            return
        try:
            name = str(stage) or "unknown"
            key = "%s_%s" % (name, protocol) if protocol else name
            try:
                seconds_f = float(seconds)
            except (TypeError, ValueError):
                return
            self.observe_duration(key, seconds_f)
            if sample_key is not None and not should_sample(
                    str(sample_key), self._sample_ratio):
                return
            try:
                n = max(0, int(count))
            except (TypeError, ValueError):
                n = 0
            self._offer(
                "trace",
                {
                    "kind": "latency",
                    "stage": name,
                    "ms": round(seconds_f * 1000.0, 3),
                    "protocol": protocol,
                    "batch_id": str(batch_id)[:128] if batch_id else None,
                    "count": n,
                    "mono_ns": time.monotonic_ns(),
                    "utc": CorrelationContext.utc_now(),
                    **self._ctx.snapshot_ids(),
                },
            )
        except Exception:
            self._note_internal_drop()

    # -- durations (histograms always; trace samples via record_latency) --
    def observe_duration(self, name: str, seconds: float) -> None:
        if not self._enabled:
            return
        try:
            key = str(name) or "unknown"
            with self._lock:
                hist = self._histograms.get(key)
                if hist is None:
                    from ._histogram import LatencyHistogram

                    hist = LatencyHistogram()
                    self._histograms[key] = hist
            hist.observe(seconds)
        except Exception:
            self._note_internal_drop()

    def summarize(self, name: str) -> dict:
        try:
            with self._lock:
                hist = self._histograms.get(str(name))
            if hist is None:
                return {"n": 0, "p50_est": None, "p95_est": None,
                        "p99_est": None, "max": None}
            return hist.summary()
        except Exception:
            return {"n": 0, "p50_est": None, "p95_est": None,
                    "p99_est": None, "max": None}

    # -- read ------------------------------------------------------------
    def maybe_agg(self, *, force: bool = False) -> bool:
        """Offer a 1s aggregate record. Rate-limited unless forced.

        The agg row carries ``window_s`` (seconds since the previous
        agg, for insight throughput = counters.received / window_s)
        and the ``latencies`` table (per-batch durations such as
        relay_post_ms for insight relay_processing). Never averages
        percentiles; raw histograms stay in ``latencies``.
        """
        if not self._enabled:
            return False
        try:
            now = time.monotonic_ns()
            with self._lock:
                if not force and now - self._last_agg_mono_ns < 1_000_000_000:
                    return False
                prev = self._last_agg_mono_ns
                init_ns = self._init_mono_ns
                self._last_agg_mono_ns = now
                counters = dict(self._counters)
                dropped = self._dropped_internal
                ids = self._ctx.snapshot_ids()
                latencies = {k: v.summary() for k, v in self._histograms.items()}
            base = prev if prev else init_ns
            window_s = max(0.0, (now - base) / 1_000_000_000) if base else 0.0
            self._offer(
                "agg",
                {
                    "kind": "agg",
                    "counters": counters,
                    "window_s": window_s,
                    "dropped_internal": dropped,
                    "latencies": latencies,
                    "mono_ns": now,
                    "utc": CorrelationContext.utc_now(),
                    **ids,
                },
            )
            return True
        except Exception:
            self._note_internal_drop()
            return False

    def _latency_snapshot(self) -> dict:
        """Histogram summaries for agg/session payloads. Never raises."""
        try:
            with self._lock:
                return {k: v.summary() for k, v in self._histograms.items()}
        except Exception:
            return {}

    def snapshot(self) -> dict:
        try:
            with self._lock:
                snap = dict(self._counters)
                snap.update(self._ctx.snapshot_ids())
                snap["schema_version"] = SCHEMA_VERSION
                snap["dropped_internal"] = self._dropped_internal
                snap["sample_ratio"] = self._sample_ratio
                snap.setdefault("equipment_seen_distinct", 0)
                snap["equipment_seen_truncated"] = \
                    self._equipment_seen_truncated
                return snap
        except Exception:
            return {"schema_version": SCHEMA_VERSION}

    def flush(self, *, timeout_s: float = 5.0) -> dict:
        try:
            if not self._enabled or self._writer is None:
                return {"written": 0, "dropped": self._dropped_internal}
            now = time.monotonic_ns()
            with self._lock:
                agg = dict(self._counters)
                ids = self._ctx.snapshot_ids()
                latencies = {k: v.summary() for k, v in self._histograms.items()}
                prev = self._last_agg_mono_ns
                init_ns = self._init_mono_ns
            base = prev if prev else init_ns
            self._offer(
                "agg",
                {
                    "kind": "agg",
                    "counters": agg,
                    "window_s": max(0.0, (now - base) / 1_000_000_000) if base else 0.0,
                    "dropped_internal": self._dropped_internal,
                    "latencies": latencies,
                    "mono_ns": now,
                    "utc": CorrelationContext.utc_now(),
                    **ids,
                },
            )
            return self._writer.flush(timeout_s=timeout_s)
        except Exception:
            self._note_internal_drop()
            return {"written": 0, "dropped": self._dropped_internal}

    def shutdown(self, *, drained: int = 0, dropped: int = 0, generated: int = 0) -> dict:
        try:
            if self._shutdown_manifest is not None:
                return dict(self._shutdown_manifest)
            if not self._enabled:
                manifest = {
                    "schema_version": SCHEMA_VERSION,
                    "received": 0,
                    "sent": 0,
                    "dropped_internal": 0,
                }
                self._shutdown_manifest = manifest
                return dict(manifest)
            now = time.monotonic_ns()
            with self._lock:
                counters = dict(self._counters)
                ids = self._ctx.snapshot_ids()
                latencies = {k: v.summary() for k, v in self._histograms.items()}
                prev = self._last_agg_mono_ns
                init_ns = self._init_mono_ns
            base = prev if prev else init_ns
            window_s = max(0.0, (now - base) / 1_000_000_000) if base else 0.0
            self._offer(
                "agg",
                {
                    "kind": "agg_final",
                    "counters": counters,
                    "window_s": window_s,
                    "dropped_internal": self._dropped_internal,
                    "latencies": latencies,
                    "mono_ns": now,
                    "utc": CorrelationContext.utc_now(),
                    **ids,
                },
            )
            self._offer(
                "session",
                {
                    "kind": "process_shutdown",
                    "counters": counters,
                    "window_s": window_s,
                    "dropped_internal": self._dropped_internal,
                    "latencies": latencies,
                    "mono_ns": now,
                    "utc": CorrelationContext.utc_now(),
                    **ids,
                },
            )
            result = self._writer.flush() if self._writer else {"written": 0}
            if self._writer:
                self._writer.stop(drain=True)
            manifest = {
                "schema_version": SCHEMA_VERSION,
                "dropped_internal": self._dropped_internal,
                "latencies": latencies,
                **ids,
                **counters,
            }
            manifest["writer"] = result
            self._shutdown_manifest = manifest
            return dict(manifest)
        except Exception:
            return {"schema_version": SCHEMA_VERSION, "dropped_internal": -1}

    # -- internals ---------------------------------------------------------
    def _emit_marker(self, name: str, detail: str) -> None:
        if not self._enabled:
            return
        with self._lock:
            ids = self._ctx.snapshot_ids()
            dropped = self._dropped_internal
        self._offer(
            "marker",
            {
                "kind": "marker",
                "name": str(name)[:128],
                "detail": str(detail)[:512],
                "dropped_internal": dropped,
                "mono_ns": time.monotonic_ns(),
                **ids,
            },
        )

    def _offer(self, stream: str, record: dict) -> None:
        writer = self._writer
        if writer is None:
            return
        record = dict(record)
        record.setdefault("schema_version", SCHEMA_VERSION)
        if not writer.offer(stream, record):
            self._note_internal_drop()

    def _offer_locked(self, stream: str, record: dict) -> None:
        ids = self._ctx.snapshot_ids()
        record.update({k: v for k, v in ids.items() if k not in record})
        writer = self._writer
        if writer is None:
            return
        record.setdefault("schema_version", SCHEMA_VERSION)
        if not writer.offer(stream, record):
            self._dropped_internal += 1

    def _note_internal_drop(self) -> None:
        try:
            with self._lock:
                self._dropped_internal += 1
        except Exception:
            pass

    @staticmethod
    def _clamp(value) -> int:
        try:
            return max(0, int(value))
        except (TypeError, ValueError):
            return 0


_instance: MeasurementFacade | None = None
_instance_lock = threading.Lock()


def measurement() -> MeasurementFacade:
    """Process-wide singleton. Disabled until initialize() runs."""
    global _instance
    with _instance_lock:
        if _instance is None:
            _instance = MeasurementFacade(enabled=False)
        return _instance
