"""Cassandra service package.

Public surface: CassandraService only. Internal modules (clients,
managers, repositories, config) are implementation details and must not
be imported by external code.
"""

from app.services.cassandra.cassandra_service import CassandraService

__all__ = ["CassandraService"]
