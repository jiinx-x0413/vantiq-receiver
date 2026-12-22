"""Postgres ConfigLoader: JSON parsing + allowlist validation, no SQL built.

Config values are validated at this boundary and trusted verbatim inside.
Table/column/schema names and SQL types are NEVER interpolated without
passing the identifier/type allowlists defined here.
"""

from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

DEFAULT_CONFIG_RELATIVE = Path("app/services/postgres/config/postgres.json")
CONFIG_PATH_ENV = "POSTGRES_CONFIG_PATH"

_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")
_ENV_NAME_RE = re.compile(r"^[A-Z_][A-Z0-9_]*$")
_TYPE_WITH_ARGS_RE = re.compile(
    r"^(VARCHAR|CHAR|NUMERIC)\s*\(\s*(\d+)(?:\s*,\s*(\d+))?\s*\)$", re.IGNORECASE
)

#: Base SQL types permitted in config. Anything else is rejected so that a
#: config file can never smuggle arbitrary SQL into DDL.
ALLOWED_SQL_TYPES = frozenset(
    {
        "TEXT",
        "VARCHAR",
        "CHAR",
        "SMALLINT",
        "INTEGER",
        "BIGINT",
        "REAL",
        "DOUBLE PRECISION",
        "NUMERIC",
        "BOOLEAN",
        "JSONB",
        "BYTEA",
        "TIMESTAMP",
        "TIMESTAMPTZ",
    }
)

ALLOWED_SSLMODES = frozenset(
    {"disable", "allow", "prefer", "require", "verify-ca", "verify-full"}
)
ALLOWED_INSERT_STRATEGIES = frozenset({"executemany", "copy"})
ALLOWED_FAILURE_POLICIES = frozenset({"raise", "return_verified", "drop"})


class PostgresConfigError(ValueError):
    """Raised for any postgres config problem (parse, shape, range, secret)."""


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_num(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _require_mapping(raw: Any, where: str) -> dict:
    if not isinstance(raw, dict):
        raise PostgresConfigError(f"postgres config: '{where}' must be a mapping")
    return raw


def _require_str(sec: dict, key: str, where: str) -> str:
    value = sec.get(key)
    if not isinstance(value, str) or not value:
        raise PostgresConfigError(
            f"postgres config: '{where}.{key}' must be a non-empty str"
        )
    return value


def _require_bool(sec: dict, key: str, where: str) -> bool:
    value = sec.get(key)
    if not isinstance(value, bool):
        raise PostgresConfigError(
            f"postgres config: '{where}.{key}' must be a bool"
        )
    return value


def _require_int(sec: dict, key: str, where: str) -> int:
    value = sec.get(key)
    if not _is_int(value):
        raise PostgresConfigError(
            f"postgres config: '{where}.{key}' must be an int"
        )
    return value


def _require_num(sec: dict, key: str, where: str) -> float:
    value = sec.get(key)
    if not _is_num(value):
        raise PostgresConfigError(
            f"postgres config: '{where}.{key}' must be a number"
        )
    return float(value)


def _check_identifier(name: str, where: str) -> str:
    if not _IDENTIFIER_RE.match(name):
        raise PostgresConfigError(
            f"postgres config: '{where}' is not a safe identifier: {name!r}"
        )
    return name


def normalize_sql_type(raw_type: str, where: str) -> str:
    """Validate a configured column type against the allowlist.

    Returns the canonical uppercase form (e.g. ``varchar(64)`` ->
    ``VARCHAR(64)``). Only VARCHAR/CHAR accept a single length arg and
    NUMERIC accepts precision[, scale]; every other type takes no args.
    """
    if not isinstance(raw_type, str) or not raw_type.strip():
        raise PostgresConfigError(f"postgres config: '{where}' type must be a str")
    text = " ".join(raw_type.strip().split()).upper()
    if text in ALLOWED_SQL_TYPES:
        return text
    match = _TYPE_WITH_ARGS_RE.match(text)
    if not match:
        raise PostgresConfigError(
            f"postgres config: '{where}' has disallowed SQL type: {raw_type!r}"
        )
    base, arg1, arg2 = match.group(1).upper(), match.group(2), match.group(3)
    if base in ("VARCHAR", "CHAR"):
        if arg2 is not None:
            raise PostgresConfigError(
                f"postgres config: '{where}' takes a single length: {raw_type!r}"
            )
        length = int(arg1)
        if not 1 <= length <= 10485760:
            raise PostgresConfigError(
                f"postgres config: '{where}' length out of range: {raw_type!r}"
            )
        return f"{base}({length})"
    # NUMERIC(precision[, scale])
    precision = int(arg1)
    scale = int(arg2) if arg2 is not None else None
    if not 1 <= precision <= 1000:
        raise PostgresConfigError(
            f"postgres config: '{where}' precision out of range: {raw_type!r}"
        )
    if scale is not None and not 0 <= scale <= precision:
        raise PostgresConfigError(
            f"postgres config: '{where}' scale out of range: {raw_type!r}"
        )
    return f"NUMERIC({precision})" if scale is None else f"NUMERIC({precision},{scale})"


def _check_env_name(name: str, where: str) -> str:
    if not isinstance(name, str) or not _ENV_NAME_RE.match(name):
        raise PostgresConfigError(
            f"postgres config: '{where}' must be an env-var name "
            f"(A-Z, 0-9, _): {name!r}"
        )
    return name


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[4]


def _apply_dotenv(env_file: str | None) -> None:
    """Fill missing secrets from a .env file; never override real environ.

    `env_file=None` means `<repo-root>/.env` when present. Missing files
    are silently ignored. Only KEY=VALUE lines are read; blanks and `#`
    comments are skipped; matching single/double quotes are stripped.
    """
    path = Path(env_file) if env_file else _repo_root() / ".env"
    try:
        text = path.read_text(encoding="utf-8")
    except OSError:
        return
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        if line.startswith("export "):
            line = line[len("export "):].strip()
        key, _, value = line.partition("=")
        key, value = key.strip(), value.strip()
        if (len(value) >= 2 and value[0] == value[-1]
                and value[0] in ("'", '"')):
            value = value[1:-1]
        if key and value and key not in os.environ:
            os.environ[key] = value


def resolve_config_path(explicit: str | None = None) -> str:
    """Determine the config file path.

    Precedence: explicit argument > POSTGRES_CONFIG_PATH env > bundled default.
    """
    if explicit:
        return explicit
    env_path = os.environ.get(CONFIG_PATH_ENV)
    if env_path:
        return env_path
    root = Path(__file__).resolve().parents[4]
    return str(root / DEFAULT_CONFIG_RELATIVE)


@dataclass(frozen=True, slots=True)
class ConnectionConfig:
    host: str
    port: int
    database: str
    username: str
    password_env: str
    connect_timeout_seconds: float
    sslmode: str
    admin_database: str
    admin_username: str
    admin_password_env: str
    create_database_if_missing: bool


@dataclass(frozen=True, slots=True)
class PoolConfig:
    min_size: int
    max_size: int
    command_timeout_seconds: float
    max_queries: int
    max_inactive_connection_lifetime: float


@dataclass(frozen=True, slots=True)
class ConcurrencyConfig:
    max_concurrent_operations: int
    max_operations_per_second: float
    acquire_timeout_seconds: float


@dataclass(frozen=True, slots=True)
class ColumnConfig:
    name: str
    type: str
    nullable: bool
    primary_key: bool = False
    unique: bool = False
    default: Any = None
    index: bool = False


@dataclass(frozen=True, slots=True)
class IndexConfig:
    name: str
    columns: tuple = ()
    unique: bool = False


@dataclass(frozen=True, slots=True)
class SchemaConfig:
    schema_name: str
    table_name: str
    create_if_missing: bool
    columns: tuple = ()
    indexes: tuple = ()

    def column_names(self) -> tuple:
        return tuple(c.name for c in self.columns)


@dataclass(frozen=True, slots=True)
class StorageConfig:
    batch_size: int
    insert_strategy: str
    store_raw_payload: bool
    batch_id_column: str
    batch_index_column: str
    payload_column: str


@dataclass(frozen=True, slots=True)
class LoadConfig:
    fetch_batch_size: int
    order_by: str
    query_timeout_seconds: float


@dataclass(frozen=True, slots=True)
class RetryConfig:
    max_attempts: int
    initial_delay_ms: int
    max_delay_ms: int
    backoff_multiplier: float


@dataclass(frozen=True, slots=True)
class ErrorHandlingConfig:
    failure_policy: str
    allow_forward_without_db: bool


@dataclass(frozen=True, slots=True)
class PostgresConfig:
    connection: ConnectionConfig
    pool: PoolConfig
    concurrency: ConcurrencyConfig
    schema: SchemaConfig
    storage: StorageConfig
    load: LoadConfig
    retry: RetryConfig
    error_handling: ErrorHandlingConfig


def _parse_column(raw: Any, i: int) -> ColumnConfig:
    sec = _require_mapping(raw, f"schema.columns[{i}]")
    name = _check_identifier(_require_str(sec, "name", f"schema.columns[{i}]"),
                             f"schema.columns[{i}].name")
    sql_type = normalize_sql_type(sec.get("type"), f"schema.columns[{i}].type")
    if "nullable" not in sec or not isinstance(sec["nullable"], bool):
        raise PostgresConfigError(
            f"postgres config: 'schema.columns[{i}].nullable' must be a bool"
        )
    for flag in ("primary_key", "unique", "index"):
        if flag in sec and not isinstance(sec[flag], bool):
            raise PostgresConfigError(
                f"postgres config: 'schema.columns[{i}].{flag}' must be a bool"
            )
    default = sec.get("default")
    if default is not None and not isinstance(default, (str, int, float, bool)):
        raise PostgresConfigError(
            f"postgres config: 'schema.columns[{i}].default' must be a scalar or null"
        )
    return ColumnConfig(
        name=name,
        type=sql_type,
        nullable=sec["nullable"],
        primary_key=bool(sec.get("primary_key", False)),
        unique=bool(sec.get("unique", False)),
        default=default,
        index=bool(sec.get("index", False)),
    )


def _parse_index(raw: Any, i: int, column_names: set) -> IndexConfig:
    sec = _require_mapping(raw, f"schema.indexes[{i}]")
    name = _check_identifier(_require_str(sec, "name", f"schema.indexes[{i}]"),
                             f"schema.indexes[{i}].name")
    cols = sec.get("columns")
    if not isinstance(cols, list) or not cols:
        raise PostgresConfigError(
            f"postgres config: 'schema.indexes[{i}].columns' must be a non-empty list"
        )
    for c in cols:
        if not isinstance(c, str) or c not in column_names:
            raise PostgresConfigError(
                f"postgres config: 'schema.indexes[{i}].columns' "
                f"references unknown column: {c!r}"
            )
    if "unique" in sec and not isinstance(sec["unique"], bool):
        raise PostgresConfigError(
            f"postgres config: 'schema.indexes[{i}].unique' must be a bool"
        )
    return IndexConfig(name=name, columns=tuple(cols),
                       unique=bool(sec.get("unique", False)))


def _parse_order_by(order_by: str, column_names: set) -> str:
    if not isinstance(order_by, str) or not order_by.strip():
        raise PostgresConfigError("postgres config: 'load.order_by' must be a str")
    parts = [p.strip() for p in order_by.split(",") if p.strip()]
    if not parts:
        raise PostgresConfigError("postgres config: 'load.order_by' must be non-empty")
    normalized: list[str] = []
    for part in parts:
        tokens = part.split()
        if len(tokens) == 1:
            col, direction = tokens[0], "ASC"
        elif len(tokens) == 2 and tokens[1].upper() in ("ASC", "DESC"):
            col, direction = tokens[0], tokens[1].upper()
        else:
            raise PostgresConfigError(
                f"postgres config: bad load.order_by term: {part!r}"
            )
        if col not in column_names:
            raise PostgresConfigError(
                f"postgres config: load.order_by references unknown column: {col!r}"
            )
        normalized.append(f"{col} {direction}")
    return ", ".join(normalized)


def _build(raw: dict) -> PostgresConfig:
    for section in ("connection", "pool", "concurrency", "schema",
                    "storage", "load", "retry", "error_handling"):
        if section not in raw:
            raise PostgresConfigError(
                f"postgres config: missing required section: '{section}'"
            )

    conn = _require_mapping(raw["connection"], "connection")
    host = _require_str(conn, "host", "connection")
    port = _require_int(conn, "port", "connection")
    if not 1 <= port <= 65535:
        raise PostgresConfigError("postgres config: 'connection.port' must be 1..65535")
    database = _require_str(conn, "database", "connection")
    username = _require_str(conn, "username", "connection")
    password_env = _check_env_name(_require_str(conn, "password_env", "connection"),
                                  "connection.password_env")
    connect_timeout = _require_num(conn, "connect_timeout_seconds", "connection")
    if connect_timeout <= 0:
        raise PostgresConfigError(
            "postgres config: 'connection.connect_timeout_seconds' must be > 0"
        )
    sslmode = _require_str(conn, "sslmode", "connection")
    if sslmode not in ALLOWED_SSLMODES:
        raise PostgresConfigError(
            f"postgres config: bad connection.sslmode: {sslmode!r}"
        )
    admin_database = _require_str(conn, "admin_database", "connection")
    admin_username = _require_str(conn, "admin_username", "connection")
    admin_password_env = _check_env_name(
        _require_str(conn, "admin_password_env", "connection"),
        "connection.admin_password_env",
    )
    create_db = _require_bool(conn, "create_database_if_missing", "connection")

    pool = _require_mapping(raw["pool"], "pool")
    min_size = _require_int(pool, "min_size", "pool")
    max_size = _require_int(pool, "max_size", "pool")
    if min_size < 1:
        raise PostgresConfigError("postgres config: 'pool.min_size' must be >= 1")
    if max_size < min_size:
        raise PostgresConfigError(
            "postgres config: 'pool.max_size' must be >= pool.min_size"
        )
    if max_size > 100:
        raise PostgresConfigError("postgres config: 'pool.max_size' must be <= 100")
    command_timeout = _require_num(pool, "command_timeout_seconds", "pool")
    if command_timeout <= 0:
        raise PostgresConfigError(
            "postgres config: 'pool.command_timeout_seconds' must be > 0"
        )
    max_queries = _require_int(pool, "max_queries", "pool")
    if max_queries < 1:
        raise PostgresConfigError("postgres config: 'pool.max_queries' must be >= 1")
    max_inactive = _require_num(pool, "max_inactive_connection_lifetime", "pool")
    if max_inactive < 0:
        raise PostgresConfigError(
            "postgres config: 'pool.max_inactive_connection_lifetime' must be >= 0"
        )

    conc = _require_mapping(raw["concurrency"], "concurrency")
    max_ops = _require_int(conc, "max_concurrent_operations", "concurrency")
    if not 1 <= max_ops <= 1024:
        raise PostgresConfigError(
            "postgres config: 'concurrency.max_concurrent_operations' must be 1..1024"
        )
    max_rps = _require_num(conc, "max_operations_per_second", "concurrency")
    if max_rps < 0:
        raise PostgresConfigError(
            "postgres config: 'concurrency.max_operations_per_second' must be >= 0 "
            "(0 disables the rate limiter)"
        )
    acquire_timeout = _require_num(conc, "acquire_timeout_seconds", "concurrency")
    if acquire_timeout <= 0:
        raise PostgresConfigError(
            "postgres config: 'concurrency.acquire_timeout_seconds' must be > 0"
        )

    schema_sec = _require_mapping(raw["schema"], "schema")
    schema_name = _check_identifier(
        _require_str(schema_sec, "schema_name", "schema"), "schema.schema_name")
    table_name = _check_identifier(
        _require_str(schema_sec, "table_name", "schema"), "schema.table_name")
    create_table = _require_bool(schema_sec, "create_if_missing", "schema")
    raw_columns = schema_sec.get("columns")
    if not isinstance(raw_columns, list) or not raw_columns:
        raise PostgresConfigError(
            "postgres config: 'schema.columns' must be a non-empty list"
        )
    columns = tuple(_parse_column(c, i) for i, c in enumerate(raw_columns))
    names = [c.name for c in columns]
    if len(set(names)) != len(names):
        raise PostgresConfigError("postgres config: 'schema.columns' names must be unique")
    raw_indexes = schema_sec.get("indexes", [])
    if not isinstance(raw_indexes, list):
        raise PostgresConfigError("postgres config: 'schema.indexes' must be a list")
    indexes = tuple(_parse_index(ix, i, set(names)) for i, ix in enumerate(raw_indexes))
    ix_names = [ix.name for ix in indexes]
    if len(set(ix_names)) != len(ix_names):
        raise PostgresConfigError("postgres config: 'schema.indexes' names must be unique")

    storage = _require_mapping(raw["storage"], "storage")
    batch_size = _require_int(storage, "batch_size", "storage")
    if not 1 <= batch_size <= 10000:
        raise PostgresConfigError(
            "postgres config: 'storage.batch_size' must be 1..10000"
        )
    insert_strategy = storage.get("insert_strategy")
    if insert_strategy not in ALLOWED_INSERT_STRATEGIES:
        raise PostgresConfigError(
            f"postgres config: bad storage.insert_strategy: {insert_strategy!r}"
        )
    store_raw = _require_bool(storage, "store_raw_payload", "storage")
    batch_id_col = _require_str(storage, "batch_id_column", "storage")
    batch_index_col = _require_str(storage, "batch_index_column", "storage")
    payload_col = _require_str(storage, "payload_column", "storage")
    for key, col in (("storage.batch_id_column", batch_id_col),
                     ("storage.batch_index_column", batch_index_col),
                     ("storage.payload_column", payload_col)):
        if col not in names:
            raise PostgresConfigError(
                f"postgres config: '{key}' references unknown column: {col!r}"
            )

    load_sec = _require_mapping(raw["load"], "load")
    fetch_batch = _require_int(load_sec, "fetch_batch_size", "load")
    if not 1 <= fetch_batch <= 10000:
        raise PostgresConfigError(
            "postgres config: 'load.fetch_batch_size' must be 1..10000"
        )
    order_by = _parse_order_by(load_sec.get("order_by"), set(names))
    query_timeout = _require_num(load_sec, "query_timeout_seconds", "load")
    if query_timeout <= 0:
        raise PostgresConfigError(
            "postgres config: 'load.query_timeout_seconds' must be > 0"
        )

    retry = _require_mapping(raw["retry"], "retry")
    max_attempts = _require_int(retry, "max_attempts", "retry")
    if not 0 <= max_attempts <= 10:
        raise PostgresConfigError(
            "postgres config: 'retry.max_attempts' must be 0..10"
        )
    initial_delay = _require_int(retry, "initial_delay_ms", "retry")
    max_delay = _require_int(retry, "max_delay_ms", "retry")
    if initial_delay < 0 or max_delay < 0:
        raise PostgresConfigError("postgres config: retry delays must be >= 0")
    if max_delay < initial_delay:
        raise PostgresConfigError(
            "postgres config: 'retry.max_delay_ms' must be >= initial_delay_ms"
        )
    backoff = retry.get("backoff_multiplier")
    if not _is_num(backoff) or float(backoff) < 1.0:
        raise PostgresConfigError(
            "postgres config: 'retry.backoff_multiplier' must be >= 1.0"
        )

    err = _require_mapping(raw["error_handling"], "error_handling")
    failure_policy = err.get("failure_policy")
    if failure_policy not in ALLOWED_FAILURE_POLICIES:
        raise PostgresConfigError(
            f"postgres config: bad error_handling.failure_policy: {failure_policy!r}"
        )
    allow_forward = _require_bool(err, "allow_forward_without_db", "error_handling")

    config = PostgresConfig(
        connection=ConnectionConfig(
            host=host, port=port, database=database, username=username,
            password_env=password_env, connect_timeout_seconds=connect_timeout,
            sslmode=sslmode, admin_database=admin_database,
            admin_username=admin_username, admin_password_env=admin_password_env,
            create_database_if_missing=create_db,
        ),
        pool=PoolConfig(
            min_size=min_size, max_size=max_size,
            command_timeout_seconds=command_timeout, max_queries=max_queries,
            max_inactive_connection_lifetime=max_inactive,
        ),
        concurrency=ConcurrencyConfig(
            max_concurrent_operations=max_ops,
            max_operations_per_second=float(max_rps),
            acquire_timeout_seconds=acquire_timeout,
        ),
        schema=SchemaConfig(
            schema_name=schema_name, table_name=table_name,
            create_if_missing=create_table, columns=columns, indexes=indexes,
        ),
        storage=StorageConfig(
            batch_size=batch_size, insert_strategy=insert_strategy,
            store_raw_payload=store_raw, batch_id_column=batch_id_col,
            batch_index_column=batch_index_col, payload_column=payload_col,
        ),
        load=LoadConfig(
            fetch_batch_size=fetch_batch, order_by=order_by,
            query_timeout_seconds=query_timeout,
        ),
        retry=RetryConfig(
            max_attempts=max_attempts, initial_delay_ms=initial_delay,
            max_delay_ms=max_delay, backoff_multiplier=float(backoff),
        ),
        error_handling=ErrorHandlingConfig(
            failure_policy=failure_policy, allow_forward_without_db=allow_forward,
        ),
    )

    # Secrets must exist in the environment (values are never stored in JSON).
    for env_name, where in ((password_env, "connection.password_env"),
                            (admin_password_env, "connection.admin_password_env")):
        if not os.environ.get(env_name):
            raise PostgresConfigError(
                f"postgres config: secret env var '{env_name}' "
                f"({where}) is missing or empty"
            )
    return config


class ConfigLoader:
    """Load and validate the postgres JSON config."""

    @staticmethod
    def load(path: str | None = None,
             *,
             env_file: str | None = None) -> PostgresConfig:
        # Fill missing secrets from <repo-root>/.env (or env_file) first;
        # real exported variables always win and are never overwritten.
        _apply_dotenv(env_file)
        resolved = resolve_config_path(path)
        try:
            with open(resolved, "r", encoding="utf-8") as fh:
                raw_text = fh.read()
        except OSError as exc:
            raise PostgresConfigError(
                f"postgres config unreadable: {resolved}: {exc}"
            ) from exc
        try:
            raw = json.loads(raw_text)
        except json.JSONDecodeError as exc:
            raise PostgresConfigError(
                f"postgres config is not valid JSON: {resolved}: {exc}"
            ) from exc
        if not isinstance(raw, dict):
            raise PostgresConfigError(
                f"postgres config must be a mapping: {resolved}"
            )
        return _build(raw)
