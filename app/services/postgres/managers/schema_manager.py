"""SchemaManager: ensure-only DDL from validated config, never destructive.

Rules:
- Every identifier and type comes from ConfigLoader-validated config, so it
  is trusted verbatim here; nothing is concatenated from caller input.
- Existing tables are reused after strict comparison. Drift raises
  SchemaMismatchError; this module never emits DROP/ALTER/TRUNCATE/DELETE.
- A managed audit column (created_at) is appended by this module, so the
  desired shape is config columns + created_at. Future migrations must be
  explicit versioned functions, not silent alters (no framework added here).
"""

from __future__ import annotations

import os
from typing import Any

from app.services.postgres.config.config_loader import PostgresConfig
from app.services.postgres.exceptions import SchemaError, SchemaMismatchError

_MANAGED_COLUMN = ("created_at", "TIMESTAMPTZ", False)

# information_schema data_type -> canonical config type.
_INFO_TYPE_MAP = {
    "text": "TEXT",
    "character varying": "VARCHAR",
    "character": "CHAR",
    "smallint": "SMALLINT",
    "integer": "INTEGER",
    "bigint": "BIGINT",
    "real": "REAL",
    "double precision": "DOUBLE PRECISION",
    "numeric": "NUMERIC",
    "boolean": "BOOLEAN",
    "jsonb": "JSONB",
    "bytea": "BYTEA",
    "timestamp without time zone": "TIMESTAMP",
    "timestamp with time zone": "TIMESTAMPTZ",
}

_SCHEMA_EXISTS_SQL = (
    "SELECT 1 FROM information_schema.schemata WHERE schema_name=$1"
)
_TABLE_EXISTS_SQL = (
    "SELECT 1 FROM information_schema.tables "
    "WHERE table_schema=$1 AND table_name=$2"
)
_COLUMNS_SQL = (
    "SELECT column_name, data_type, is_nullable "
    "FROM information_schema.columns "
    "WHERE table_schema=$1 AND table_name=$2 ORDER BY ordinal_position"
)
_INDEXES_SQL = (
    "SELECT indexname FROM pg_indexes WHERE schemaname=$1 AND tablename=$2"
)


def _redact(text: str, secrets: list[str]) -> str:
    for secret in secrets:
        if secret:
            text = text.replace(secret, "***")
    return text


def _quote(name: str) -> str:
    return f'"{name}"'


class SchemaManager:
    """Ensures schema/table/indexes exist and match config."""

    def __init__(self, config: PostgresConfig, client: Any) -> None:
        self._config = config
        self._client = client

    def _secrets(self) -> list[str]:
        found: list[str] = []
        for env_name in (
            self._config.connection.password_env,
            self._config.connection.admin_password_env,
        ):
            value = os.environ.get(env_name)
            if value:
                found.append(value)
        return found

    @property
    def _schema(self) -> str:
        return self._config.schema.schema_name

    @property
    def _table(self) -> str:
        return self._config.schema.table_name

    def _fqtn(self) -> str:
        return f"{_quote(self._schema)}.{_quote(self._table)}"

    def _desired_columns(self) -> list[tuple[str, str, bool]]:
        """(name, canonical type, nullable) for config columns + managed one."""
        cols = [(c.name, c.type, c.nullable) for c in self._config.schema.columns]
        cols.append(_MANAGED_COLUMN)
        return cols

    def _column_ddl(self, name: str, sql_type: str, nullable: bool,
                    unique: bool = False, primary_key: bool = False,
                    default: Any = None) -> str:
        parts = [_quote(name), sql_type]
        if primary_key:
            parts.append("PRIMARY KEY")
        if not nullable:
            parts.append("NOT NULL")
        if unique:
            parts.append("UNIQUE")
        if default is not None:
            if isinstance(default, bool):
                parts.append(f"DEFAULT {str(default).upper()}")
            elif isinstance(default, (int, float)):
                parts.append(f"DEFAULT {default}")
            else:
                parts.append(f"DEFAULT '{default}'")
        return " ".join(parts)

    def _create_table_sql(self) -> str:
        defs = [
            self._column_ddl(c.name, c.type, c.nullable,
                             unique=c.unique, primary_key=c.primary_key,
                             default=c.default)
            for c in self._config.schema.columns
        ]
        defs.append(
            f'{_quote(_MANAGED_COLUMN[0])} {_MANAGED_COLUMN[1]} '
            f"NOT NULL DEFAULT now()"
        )
        return f"CREATE TABLE {self._fqtn()} ({', '.join(defs)})"

    def _create_index_sql(self, name: str, columns: tuple,
                            unique: bool = False) -> str:
        cols = ", ".join(_quote(c) for c in columns)
        kind = "CREATE UNIQUE INDEX" if unique else "CREATE INDEX"
        return f"{kind} {_quote(name)} ON {self._fqtn()} ({cols})"

    async def ensure_schema(self) -> str:
        exists = await self._client.fetchval(_SCHEMA_EXISTS_SQL, self._schema)
        if exists:
            return "exists"
        if not self._config.schema.create_if_missing:
            raise SchemaError(
                f'postgres schema "{self._schema}" does not exist '
                f"(create_if_missing is false)"
            )
        await self._client.execute(f"CREATE SCHEMA {_quote(self._schema)}")
        return "created"

    async def ensure_table(self) -> str:
        exists = await self._client.fetchval(
            _TABLE_EXISTS_SQL, self._schema, self._table
        )
        if not exists:
            if not self._config.schema.create_if_missing:
                raise SchemaError(
                    f"postgres table {self._fqtn()} does not exist "
                    f"(create_if_missing is false)"
                )
            await self._client.execute(self._create_table_sql())
            await self._ensure_indexes()
            return "created"
        await self._check_drift()
        await self._ensure_indexes()
        return "exists"

    async def ensure_all(self) -> dict:
        schema = await self.ensure_schema()
        table = await self.ensure_table()
        return {"schema": schema, "table": table}

    async def _ensure_indexes(self) -> None:
        wanted = {ix.name: ix for ix in self._config.schema.indexes}
        if not wanted:
            return
        # A catalog-read failure must fail loudly: guessing "missing" and
        # issuing DDL would mask outages with confusing follow-up errors.
        rows = await self._client.fetch(_INDEXES_SQL, self._schema, self._table)
        present = {r["indexname"] for r in rows if "indexname" in r}
        for name, ix in wanted.items():
            if name not in present:
                await self._client.execute(
                    self._create_index_sql(name, ix.columns,
                                           unique=bool(ix.unique)))

    async def _check_drift(self) -> None:
        rows = await self._client.fetch(_COLUMNS_SQL, self._schema, self._table)
        actual = {
            r["column_name"]: (
                _INFO_TYPE_MAP.get(str(r["data_type"]).lower(),
                                   str(r["data_type"]).upper()),
                str(r["is_nullable"]).upper() == "YES",
            )
            for r in rows
        }
        problems: list[str] = []
        for name, sql_type, nullable in self._desired_columns():
            if name not in actual:
                problems.append(f"missing column {name!r}")
                continue
            actual_type, actual_nullable = actual[name]
            if actual_type != sql_type:
                problems.append(
                    f"column {name!r} type mismatch: "
                    f"table has {actual_type}, config wants {sql_type}"
                )
            if actual_nullable != nullable:
                problems.append(
                    f"column {name!r} nullability mismatch: "
                    f"table is {'nullable' if actual_nullable else 'NOT NULL'}, "
                    f"config wants {'nullable' if nullable else 'NOT NULL'}"
                )
        desired_names = {n for n, _, _ in self._desired_columns()}
        for name in sorted(set(actual) - desired_names):
            problems.append(f"extra column {name!r} not in config")
        if problems:
            raise SchemaMismatchError(
                f"postgres table {self._fqtn()} does not match config "
                f"(refusing to auto-alter): " + "; ".join(problems)
            )
