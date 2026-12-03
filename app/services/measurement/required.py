"""Required-signal catalog: which (type, signal) pairs are mandatory.

Pure data + matching. Counting lives on the facades
(``record_required``); this module never touches I/O beyond one YAML
read at load. A missing or broken catalog disables silently (empty),
so measurement can never break the pipeline.
"""

from __future__ import annotations

from typing import Dict, Optional, Tuple


class RequiredCatalog:
    """(equipment_type, signal_id) -> expected_interval_s."""

    def __init__(self, entries: Optional[Dict[Tuple[str, str], float]] = None
                 ) -> None:
        self._entries: Dict[Tuple[str, str], float] = dict(entries or {})

    @property
    def size(self) -> int:
        return len(self._entries)

    def matches(self, equipment_type, signal_id) -> Optional[float]:
        """Expected interval seconds, or None when not required."""
        try:
            key = (str(equipment_type), str(signal_id))
        except Exception:
            return None
        value = self._entries.get(key)
        try:
            interval = float(value) if value is not None else None
        except (TypeError, ValueError):
            return None
        if interval is None or interval <= 0:
            return None
        return interval

    def check_and_count(self, facade, role: str, equipment_type,
                        signal_id) -> bool:
        """Count one delivered/applied required signal. Never raises."""
        try:
            if self.matches(equipment_type, signal_id) is None:
                return False
            facade.record_required(role)
            return True
        except Exception:
            return False


_default_cache: dict = {}


def get_default_catalog(path: str | None = None) -> RequiredCatalog:
    """Cached default catalog (env REQUIRED_SIGNALS_PATH or ./configs).

    Missing file disables silently. Never raises.
    """
    import os

    key = path or os.environ.get("REQUIRED_SIGNALS_PATH", "") or \
        "configs/required_signals.yaml"
    hit = _default_cache.get(key)
    if hit is not None:
        return hit
    catalog = load_required_catalog(key)
    _default_cache[key] = catalog
    return catalog


def load_required_catalog(path: str) -> RequiredCatalog:
    """Load catalog YAML; missing/broken file -> empty (disabled)."""
    try:
        import yaml  # type: ignore[import]
    except Exception:
        return RequiredCatalog()
    try:
        with open(path, encoding="utf-8") as handle:
            raw = yaml.safe_load(handle)
    except Exception:
        return RequiredCatalog()
    try:
        entries = {}
        signals = (raw or {}).get("signals", []) or []
        for entry in signals:
            if not isinstance(entry, dict):
                continue
            etype = entry.get("equipment_type")
            sid = entry.get("signal_id")
            interval = entry.get("expected_interval_s")
            if not etype or not sid:
                continue
            try:
                seconds = float(interval)
            except (TypeError, ValueError):
                continue
            if seconds <= 0:
                continue
            entries[(str(etype), str(sid))] = seconds
    except Exception:
        return RequiredCatalog()
    return RequiredCatalog(entries)
