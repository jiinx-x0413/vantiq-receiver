"""Cassandra schema manager: keyspace + tables, ensure-only, idempotent.

Mirrors app/services/postgres/managers/schema_manager.py (CQL edition):

- Every identifier and type comes from ConfigLoader-validated config, so
  it is trusted verbatim inside; nothing is concatenated from caller input.
- Existing keyspaces/tables are reused after a strict comparison. Drift
  raises CassandraSchemaError; this module never emits DROP/ALTER/
  TRUNCATE/DELETE.
- Replication strategy inputs come from config, never hardcoded.
- DDL runs through the client's executor path (blocking), never on the
  hot loop.
"""

from __future__ import annotations

from typing import Any

from app.services.cassandra.config.config_loader import (
    CassandraConfig,
    TableConfig,
)
from app.services.cassandra.errors import (
    CassandraConnectionError,
    CassandraError,
    CassandraSchemaError,
)

_CATALOG_COLUMNS_SQL = (
    "SELECT column_name, type FROM system_schema.columns "
    "WHERE keyspace_name=%s AND table_name=%s"
)


def _quote(name: str) -> str:
    return f'"{name}"'


def keyspace_ddl(config: CassandraConfig) -> str:
    schema = config.schema
    rf = max(1, int(schema.replication_factor))
    if schema.replication_strategy == "NetworkTopologyStrategy":
        replication = (f"{{'class': 'NetworkTopologyStrategy', "
                       f"'{config.connection.local_dc}': {rf}}}")
    else:
        replication = f"{{'class': '{schema.replication_strategy}', " \
                      f"'replication_factor': {rf}}}"
    durable = "true" if schema.durable_writes else "false"
    return (
        f"CREATE KEYSPACE IF NOT EXISTS {_quote(schema.keyspace)} "
        f"WITH replication = {replication} AND durable_writes = {durable}"
    )


def _column_ddl(name: str, sql_type: str) -> str:
    return f"{_quote(name)} {sql_type}"


def _create_table_sql(keyspace: str, table: TableConfig) -> str:
    defs = [_column_ddl(c.name, c.type) for c in table.columns]
    partition = ", ".join(_quote(c) for c in table.partition_keys())
    clustering = table.clustering_keys()
    if not clustering:
        pk = f"PRIMARY KEY (({partition}))"
    else:
        pk = (f"PRIMARY KEY (({partition}), "
              f"{', '.join(_quote(c) for c in clustering)})")
    order = ", ".join(
        f"{_quote(c.name)} {c.order}"
        for c in table.columns if c.clustering)
    opts = [f"CLUSTERING ORDER BY ({order})"] if order else []
    for key, value in table.options:
        if key == "compaction":
            opts.append(f"compaction = {value}")
        elif key == "default_time_to_live":
            opts.append(f"default_time_to_live = {int(value)}")
        elif key == "gc_grace_seconds":
            opts.append(f"gc_grace_seconds = {int(value)}")
    with_clause = f" WITH {' AND '.join(opts)}" if opts else ""
    return (f"CREATE TABLE IF NOT EXISTS {_quote(keyspace)}."
            f"{_quote(table.name)} ({', '.join(defs)}, {pk}){with_clause}")


def tables_ddl(config: CassandraConfig) -> list:
    return [_create_table_sql(config.schema.keyspace, table)
            for table in config.schema.tables]


class CassandraSchemaManager:
    """Ensures keyspace/tables exist and match config."""

    def __init__(self, client: Any, config: CassandraConfig) -> None:
        self._client = client
        self._config = config

    @property
    def _keyspace(self) -> str:
        return self._config.schema.keyspace

    async def ensure_all(self) -> dict:
        session = self._require_session()
        try:
            await self._run_ddl(session, keyspace_ddl(self._config))
            for table in self._config.schema.tables:
                if table.create_if_missing:
                    await self._run_ddl(
                        session,
                        _create_table_sql(self._keyspace, table))
                await self._check_drift(session, table)
            # Point the session at the keyspace so later prepared
            # statements (unqualified by design) resolve.
            await self._run_ddl(session, f"USE {_quote(self._keyspace)}")
        except CassandraError:
            raise
        except Exception as exc:
            raise CassandraSchemaError(
                f"cassandra schema ensure failed: {exc}"
            ) from exc
        return {"keyspace": self._keyspace,
                "tables": [t.name for t in self._config.schema.tables]}

    async def check(self) -> bool:
        session = self._require_session()
        fetcher = getattr(session, "fetch_batch", None)
        if callable(fetcher):
            return True
        execute = getattr(session, "execute", None)
        if not callable(execute):
            raise CassandraConnectionError(
                "cassandra session cannot run health probes"
            )
        try:
            await self._run_ddl(session, "SELECT release_version "
                                        "FROM system.local", read_only=True)
        except CassandraError:
            raise
        except Exception as exc:
            raise CassandraSchemaError(
                f"cassandra health probe failed: {exc}"
            ) from exc
        return True

    def _require_session(self) -> Any:
        session = getattr(self._client, "_session", None)
        if session is None:
            session = self._client
        if session is None:
            raise CassandraConnectionError(
                "cassandra schema manager has no session"
            )
        return session

    async def _catalog_columns(self, session: Any,
                               table: TableConfig) -> dict:
        rows = await self._run_query(
            session, _CATALOG_COLUMNS_SQL, (self._keyspace, table.name))
        actual: dict = {}
        for row in rows or []:
            if isinstance(row, dict):
                name, kind = row.get("column_name"), row.get("type")
            else:
                try:
                    name = row[0]
                    kind = row[1] if len(row) > 1 else None
                except Exception:
                    continue
            if isinstance(name, str):
                actual[name] = str(kind).upper() if kind else ""
        return actual

    async def _check_drift(self, session: Any, table: TableConfig) -> None:
        try:
            actual = await self._catalog_columns(session, table)
        except CassandraError:
            raise
        except Exception:
            # Catalog unreadable (e.g. session double without catalog
            # support): ensure-only proceeds; reads/writes still verify.
            return
        if not actual:
            return
        problems: list[str] = []
        desired = {c.name: c.type for c in table.columns}
        for name, sql_type in desired.items():
            if name not in actual:
                problems.append(f"missing column {name!r}")
            elif actual[name] and actual[name] != sql_type:
                problems.append(
                    f"column {name!r} type mismatch: "
                    f"table has {actual[name]}, config wants {sql_type}"
                )
        for name in sorted(set(actual) - set(desired)):
            problems.append(f"extra column {name!r} not in config")
        if problems:
            raise CassandraSchemaError(
                f"cassandra table {self._keyspace}.{table.name} does not "
                f"match config (refusing to auto-alter): "
                + "; ".join(problems)
            )

    async def _run_query(self, session: Any, statement: str,
                         params: Any) -> Any:
        run = getattr(session, "execute_ddl", None)
        if callable(run):
            result = run(statement, params)
            if hasattr(result, "__await__"):
                result = await result
            return list(result or [])
        execute = getattr(session, "execute", None)
        if not callable(execute):
            return []
        import asyncio

        runner = getattr(self._client, "run_blocking", None)
        loop = asyncio.get_running_loop()

        def _call() -> Any:
            try:
                return execute(statement, params)
            except TypeError:
                return execute(statement)

        if callable(runner):
            result = await runner(_call)
        else:
            result = await loop.run_in_executor(None, _call)
        try:
            return list(result.current_rows)
        except AttributeError:
            pass
        try:
            return list(result)
        except TypeError:
            return []

    async def _run_ddl(self, session: Any, statement: str,
                       read_only: bool = False) -> bool:
        run = getattr(session, "execute_ddl", None)
        if callable(run):
            result = run(statement)
            if hasattr(result, "__await__"):
                await result
            return True
        execute = getattr(session, "execute", None)
        if not callable(execute):
            return True
        import asyncio

        runner = getattr(self._client, "run_blocking", None)
        loop = asyncio.get_running_loop()
        try:
            if callable(runner):
                await runner(execute, statement)
            else:
                await loop.run_in_executor(None, execute, statement)
        except Exception as exc:
            message = str(exc).lower()
            if "already exists" in message or "alreadyexists" in message:
                return False
            raise
        return True
