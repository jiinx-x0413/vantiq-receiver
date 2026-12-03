"""Cassandra exception taxonomy (no secrets in messages).

Mirrors the role of postgres/exceptions.py without reusing it: the two
drivers fail in disjoint ways, so sharing one hierarchy would leak one
backend's assumptions into the other. The service retries only timeouts,
unavailability, and connection loss; everything else fails fast to the
failure policy.
"""

from __future__ import annotations


class CassandraError(Exception):
    """Base for all cassandra-module failures."""


class CassandraConnectionError(CassandraError):
    """Cluster unreachable, auth refused, or session never established."""


class CassandraSchemaError(CassandraError):
    """Keyspace/table cannot be ensured (exists check failed, DDL refused)."""


class CassandraValidationError(CassandraError):
    """Caller-side input (records, batch_id, payload) is invalid. No retry."""


class CassandraAcquireTimeoutError(CassandraError):
    """No session operation slot within acquire_timeout_seconds."""


class CassandraTimeoutError(CassandraError):
    """Read or write exceeded its timeout budget. Retried."""


class CassandraQueryTimeoutError(CassandraTimeoutError):
    """Statement exceeded its query/command timeout."""


class CassandraUnavailableError(CassandraError):
    """Not enough replicas up (Unavailable/NoHostAvailable/Overloaded). Retried."""


class CassandraSaveError(CassandraError):
    """Batch write failed or write-ACK verification did not converge."""


class CassandraLoadError(CassandraError):
    """Batch read failed or stored payload cannot be restored."""


def classify(exc: BaseException) -> CassandraError:
    """Map a driver (or timeout) exception onto the retry taxonomy.

    Boundary-only: callers above the client never import the driver.
    Unknown exceptions become CassandraSaveError (fail-closed) so an
    unmapped failure can never slip through as success.
    """
    if isinstance(exc, CassandraError):
        return exc
    name = type(exc).__name__
    message = str(exc)
    transient_names = {
        "Timeout",
        "ReadTimeout",
        "WriteTimeout",
        "CoordinationFailure",
        "NoHostAvailable",
        "Unavailable",
        "Overloaded",
        "ConnectionException",
        "ConnectionShutdown",
        "OperationTimedOut",
        "TimeoutError",
    }
    if isinstance(exc, TimeoutError) or name in transient_names:
        return CassandraTimeoutError(f"cassandra operation timed out: {message}")
    if "unauthorized" in message.lower() or "authentication" in message.lower():
        return CassandraConnectionError(
            f"cassandra auth failed: {message}"
        )
    validation_markers = ("syntax", "invalid query", "already exists",
                          "unauthorized", "invalid")
    lowered = message.lower()
    if any(marker in lowered for marker in validation_markers):
        return CassandraSaveError(f"cassandra rejected request: {message}")
    return CassandraSaveError(f"cassandra operation failed: {message}")
