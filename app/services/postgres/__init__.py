"""Postgres service package.

Public surface: PostgresService only. Internal modules (clients,
managers, repositories, config) are implementation details and must not
be imported by external code.
"""

from app.services.postgres.postgres_service import PostgresService

__all__ = ["PostgresService"]
