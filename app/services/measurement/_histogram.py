"""Fixed-bucket latency histogram. Percentiles come only from here."""

from __future__ import annotations

from ._schema import BUCKET_EDGES_MS


class LatencyHistogram:
    """O(1) insert. p50/p95/p99 are estimates with n attached."""

    def __init__(self, edges: tuple = BUCKET_EDGES_MS, cap: int = 100000) -> None:
        self._edges = tuple(edges)
        self._buckets = [0] * (len(self._edges) + 1)
        self._n = 0
        self._max = None
        self._dropped = 0
        self._cap = max(1, cap)

    def observe(self, value_s: float) -> None:
        try:
            value_ms = float(value_s) * 1000.0
        except (TypeError, ValueError):
            return
        if self._n >= self._cap:
            self._dropped += 1
            return
        self._n += 1
        if self._max is None or value_ms > self._max:
            self._max = value_ms
        for i, edge in enumerate(self._edges):
            if value_ms <= edge:
                self._buckets[i] += 1
                return
        self._buckets[-1] += 1

    def _quantile(self, q: float):
        if not self._n:
            return None
        rank = min(self._n, max(1, int(-(-q * self._n // 1))))
        total = 0
        for i, count in enumerate(self._buckets):
            total += count
            if total >= rank:
                if i < len(self._edges):
                    est_ms = self._edges[i]
                else:
                    est_ms = self._max or 0.0
                if self._max is not None:
                    est_ms = min(est_ms, self._max)
                return est_ms / 1000.0
        if self._max is not None:
            return self._max / 1000.0
        return 0.0

    def summary(self) -> dict:
        # Percentiles are bucket-edge estimates, marked _est per the
        # measurement contract, and never exceed the observed max.
        return {
            "n": self._n,
            "p50_est": self._quantile(0.50),
            "p95_est": self._quantile(0.95),
            "p99_est": self._quantile(0.99),
            "max": (self._max / 1000.0) if self._max is not None else None,
            "dropped": self._dropped,
        }
