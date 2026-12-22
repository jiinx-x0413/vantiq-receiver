"""Storage backend factory: select postgres vs cassandra from settings.

Single selection point for the whole app. Only the selected backend's
module is imported here, so the unselected backend is never constructed,
never connected, and never even imported.
"""

from __future__ import annotations

from typing import Any


def selected_backend(settings: Any) -> str:
    """Normalize settings.database to "postgres" or "cassandra".

    Missing/blank means "postgres" (legacy default). Anything else
    raises a clear error at startup instead of silently picking one.
    """
    raw = getattr(settings, "database", None) or "postgres"
    backend = str(raw).strip().lower()
    if backend not in ("postgres", "cassandra"):
        raise RuntimeError(
            f"unknown storage backend {raw!r} "
            f"(want DATABASE=postgres|cassandra)"
        )
    return backend


def create_storage_service(settings: Any) -> Any:
    """Build (not yet initialize) the selected storage service.

    Returns None when storage is disabled (DATABASE_ENABLED=0),
    regardless of which backend is selected — this preserves the legacy
    pass-through behavior. Callers own initialize()/close().
    """
    if not getattr(settings, "database_enabled", False):
        return None
    backend = selected_backend(settings)
    if backend == "cassandra":
        from app.services.cassandra import CassandraService

        return CassandraService(
            config_path=getattr(settings, "cassandra_config_path", None)
            or None)
    from app.services.postgres import PostgresService

    return PostgresService(
        config_path=getattr(settings, "postgres_config_path", None) or None)
