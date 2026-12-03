"""Postgres exception taxonomy (no secrets in messages)."""

from __future__ import annotations

from app.services.postgres.config.config_loader import (  # noqa: F401  (canonical)
    PostgresConfigError,
)


class PostgresError(Exception):
    """Base for all postgres-module failures."""


class PostgresConnectionError(PostgresError):
    """Server unreachable, refused, or check timed out."""


class DatabaseMissingError(PostgresError):
    """Target database does not exist and creation is disabled."""


class DatabaseCreationError(PostgresError):
    """CREATE DATABASE failed (permission, race lost, admin unreachable)."""


class PoolInitError(PostgresError):
    """Connection pool could not be created."""


class AcquireTimeoutError(PostgresError):
    """No connection/semaphore slot within acquire_timeout_seconds."""


class QueryTimeoutError(PostgresError):
    """Statement exceeded its query/command timeout."""


class SchemaError(PostgresError):
    """Schema/table cannot be ensured (missing and creation disabled)."""


class SchemaMismatchError(SchemaError):
    """Existing table structure differs from config; never auto-altered."""


class SaveValidationError(PostgresError):
    """Caller-side input (records, batch_id, raw payloads) is invalid."""


class SaveError(PostgresError):
    """Batch write failed or count verification did not converge."""


class LoadError(PostgresError):
    """Batch read failed or stored payload cannot be restored."""
