"""Backend-common storage contract (DB-neutral seam).

StorageService is 1:1 with the real PostgresService public API
(docs/cassandra-migration/01-codebase-audit.md section 2.1). Cassandra
implements it structurally; Postgres satisfies it without modification.
Backend selection lives in app/services/storage_factory.py
(create_storage_service), driven by Settings.database.

Contract notes (pinned by review, do not drift without sign-off):
- save_and_load is verified-forward: both backends must return only
  read-back rows for the requested batch and fail closed (raise, or []
  under drop/return_verified) on any mismatch. The PG implementation
  predates this contract and performs no content comparison; the
  Cassandra implementation enforces it. New callers must assume the
  verified semantics.
- prepare_rows is pure CPU validation but, like Postgres, requires an
  initialized service: save/load/prepare_rows/persist_rows all raise
  before initialize() succeeds.
- SaveResult is structural, not nominal: PG returns its own SaveResult
  type, Cassandra returns this one. Cross-backend code must compare
  fields (batch_id/requested/stored), never type identity.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Protocol


@dataclass(frozen=True, slots=True)
class SaveResult:
    batch_id: str
    requested: int
    stored: int


class StorageService(Protocol):
    """Minimal common surface both backends implement."""

    def __init__(
        self,
        config_path: Any = None,
        *,
        config: Any = None,
        client_factory: Any = None,
        admin_factory: Any = None,
    ) -> None: ...

    @property
    def is_initialized(self) -> bool: ...

    @property
    def allow_forward_without_db(self) -> bool: ...

    @property
    def max_batch_size(self) -> int: ...

    async def initialize(self) -> dict: ...

    def prepare_rows(self, records: Any, batch_id: str) -> list: ...

    async def persist_rows(self, rows: list, batch_id: str) -> SaveResult: ...

    async def save(
        self,
        records: Any,
        batch_id: Any = None,
        raw_payloads: Any = None,
    ) -> SaveResult: ...

    async def load(self, batch_id: str, *, limit: Any = None) -> list: ...

    async def save_and_load(
        self,
        records: Any,
        batch_id: Any = None,
        raw_payloads: Any = None,
    ) -> list: ...

    async def health_check(self) -> dict: ...

    async def close(self) -> None: ...
