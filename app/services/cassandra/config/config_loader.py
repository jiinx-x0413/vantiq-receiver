"""Cassandra ConfigLoader: JSON parsing + allowlist validation, no CQL built.

Mirrors app/services/postgres/config/config_loader.py. Config values are
validated at this boundary and trusted verbatim inside. Keyspace, table,
and column names are NEVER interpolated without passing the identifier
allowlist defined here.
"""

from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

DEFAULT_CONFIG_RELATIVE = Path("app/services/cassandra/config/cassandra.json")
CONFIG_PATH_ENV = "CASSANDRA_CONFIG_PATH"

_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")
_ENV_NAME_RE = re.compile(r"^[A-Z_][A-Z0-9_]*$")
_COMPACTION_RE = re.compile(r"^\{.*\}$", re.DOTALL)

#: CQL column types permitted in config. Anything else is rejected so that
#: a config file can never smuggle arbitrary CQL into DDL.
ALLOWED_CQL_TYPES = frozenset(
    {
        "TEXT",
        "ASCII",
        "INT",
        "BIGINT",
        "SMALLINT",
        "TINYINT",
        "BOOLEAN",
        "DOUBLE",
        "FLOAT",
        "TIMESTAMP",
        "DATE",
        "TIME",
        "UUID",
        "TIMEUUID",
        "BLOB",
        "INET",
    }
)

ALLOWED_CONSISTENCY = frozenset(
    {
        "ONE",
        "TWO",
        "THREE",
        "QUORUM",
        "ALL",
        "LOCAL_QUORUM",
        "EACH_QUORUM",
        "LOCAL_ONE",
    }
)

ALLOWED_REPLICATION_STRATEGIES = frozenset(
    {"SimpleStrategy", "NetworkTopologyStrategy"}
)

ALLOWED_FAILURE_POLICIES = frozenset({"raise", "return_verified", "drop"})
ALLOWED_ORDERS = frozenset({"ASC", "DESC"})


class CassandraConfigError(ValueError):
    """Raised for any cassandra config problem (parse, shape, range, secret)."""


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_num(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _require_mapping(raw: Any, where: str) -> dict:
    if not isinstance(raw, dict):
        raise CassandraConfigError(
            f"cassandra config: '{where}' must be a mapping"
        )
    return raw


def _require_str(sec: dict, key: str, where: str) -> str:
    value = sec.get(key)
    if not isinstance(value, str) or not value:
        raise CassandraConfigError(
            f"cassandra config: '{where}.{key}' must be a non-empty str"
        )
    return value


def _optional_str(sec: dict, key: str, where: str) -> str:
    value = sec.get(key, "")
    if not isinstance(value, str):
        raise CassandraConfigError(
            f"cassandra config: '{where}.{key}' must be a str"
        )
    return value


def _require_bool(sec: dict, key: str, where: str) -> bool:
    value = sec.get(key)
    if not isinstance(value, bool):
        raise CassandraConfigError(
            f"cassandra config: '{where}.{key}' must be a bool"
        )
    return value


def _require_int(sec: dict, key: str, where: str) -> int:
    value = sec.get(key)
    if not _is_int(value):
        raise CassandraConfigError(
            f"cassandra config: '{where}.{key}' must be an int"
        )
    return value


def _require_num(sec: dict, key: str, where: str) -> float:
    value = sec.get(key)
    if not _is_num(value):
        raise CassandraConfigError(
            f"cassandra config: '{where}.{key}' must be a number"
        )
    return float(value)


def _check_identifier(name: str, where: str) -> str:
    if not isinstance(name, str) or not _IDENTIFIER_RE.match(name):
        raise CassandraConfigError(
            f"cassandra config: '{where}' is not a safe identifier: {name!r}"
        )
    return name


def _check_env_name(name: str, where: str) -> str:
    if name == "":
        return name
    if not isinstance(name, str) or not _ENV_NAME_RE.match(name):
        raise CassandraConfigError(
            f"cassandra config: '{where}' must be an env-var name "
            f"(A-Z, 0-9, _): {name!r}"
        )
    return name


def normalize_cql_type(raw_type: str, where: str) -> str:
    """Validate a configured column type against the allowlist."""
    if not isinstance(raw_type, str) or not raw_type.strip():
        raise CassandraConfigError(f"cassandra config: '{where}' type must be a str")
    text = " ".join(raw_type.strip().split()).upper()
    if text not in ALLOWED_CQL_TYPES:
        raise CassandraConfigError(
            f"cassandra config: '{where}' has disallowed CQL type: {raw_type!r}"
        )
    return text


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[4]


def _apply_dotenv(env_file: str | None = None) -> None:
    """Fill missing secrets from a .env file; never override real environ."""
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

    Precedence: explicit argument > CASSANDRA_CONFIG_PATH env > bundled default.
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
    contact_points: tuple
    port: int
    local_dc: str
    username: str
    password_env: str
    connect_timeout_seconds: float
    request_timeout_seconds: float
    consistency: str


@dataclass(frozen=True, slots=True)
class SessionConfig:
    max_concurrent_operations: int
    max_operations_per_second: float
    acquire_timeout_seconds: float


@dataclass(frozen=True, slots=True)
class ColumnConfig:
    name: str
    type: str
    partition_key: bool = False
    clustering: bool = False
    order: str = "ASC"


@dataclass(frozen=True, slots=True)
class TableConfig:
    name: str
    create_if_missing: bool
    columns: tuple = ()
    options: tuple = ()

    def column_names(self) -> tuple:
        return tuple(c.name for c in self.columns)

    def partition_keys(self) -> tuple:
        return tuple(c.name for c in self.columns if c.partition_key)

    def clustering_keys(self) -> tuple:
        return tuple(c.name for c in self.columns if c.clustering)


@dataclass(frozen=True, slots=True)
class SchemaConfig:
    keyspace: str
    create_if_missing: bool
    replication_strategy: str
    replication_factor: int
    durable_writes: bool
    tables: tuple = ()


@dataclass(frozen=True, slots=True)
class StorageConfig:
    batch_size: int
    dedup_lwt: bool


@dataclass(frozen=True, slots=True)
class LoadConfig:
    fetch_page_size: int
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
class CassandraConfig:
    connection: ConnectionConfig
    session: SessionConfig
    schema: SchemaConfig
    storage: StorageConfig
    load: LoadConfig
    retry: RetryConfig
    error_handling: ErrorHandlingConfig


def _parse_contact_points(raw: Any) -> tuple:
    if isinstance(raw, str):
        points = tuple(p.strip() for p in raw.split(",") if p.strip())
    elif isinstance(raw, list) and all(isinstance(p, str) for p in raw):
        points = tuple(p.strip() for p in raw if p.strip())
    else:
        raise CassandraConfigError(
            "cassandra config: 'connection.contact_points' must be a "
            "comma-separated str or a list of str"
        )
    if not points:
        raise CassandraConfigError(
            "cassandra config: 'connection.contact_points' must be non-empty"
        )
    return points


def _parse_column(raw: Any, i: int, table: str) -> ColumnConfig:
    sec = _require_mapping(raw, f"schema.tables[{table}].columns[{i}]")
    name = _check_identifier(
        _require_str(sec, "name", f"schema.tables[{table}].columns[{i}]"),
        f"schema.tables[{table}].columns[{i}].name")
    sql_type = normalize_cql_type(
        sec.get("type"), f"schema.tables[{table}].columns[{i}].type")
    partition_key = bool(sec.get("partition_key", False))
    clustering = bool(sec.get("clustering", False))
    if not isinstance(sec.get("partition_key", False), bool):
        raise CassandraConfigError(
            f"cassandra config: 'schema.tables[{table}].columns[{i}]."
            "partition_key' must be a bool"
        )
    if not isinstance(sec.get("clustering", False), bool):
        raise CassandraConfigError(
            f"cassandra config: 'schema.tables[{table}].columns[{i}]."
            "clustering' must be a bool"
        )
    order = str(sec.get("order", "ASC")).upper()
    if order not in ALLOWED_ORDERS:
        raise CassandraConfigError(
            f"cassandra config: bad clustering order: {sec.get('order')!r}"
        )
    if partition_key and clustering:
        raise CassandraConfigError(
            f"cassandra config: column {name!r} cannot be both partition "
            "key and clustering key"
        )
    return ColumnConfig(name=name, type=sql_type,
                        partition_key=partition_key,
                        clustering=clustering, order=order)


def _parse_options(raw: Any, table: str) -> tuple:
    if raw is None:
        return ()
    sec = _require_mapping(raw, f"schema.tables[{table}].options")
    out: list = []
    if "compaction" in sec:
        compaction = sec["compaction"]
        if not isinstance(compaction, str) or not _COMPACTION_RE.match(
                compaction.strip()):
            raise CassandraConfigError(
                f"cassandra config: 'schema.tables[{table}].options."
                "compaction' must look like \"{'class': ...}\""
            )
        out.append(("compaction", compaction.strip()))
    for key in ("gc_grace_seconds", "default_time_to_live"):
        if key in sec:
            value = sec[key]
            if not _is_int(value) or value < 0:
                raise CassandraConfigError(
                    f"cassandra config: 'schema.tables[{table}].options."
                    f"{key}' must be an int >= 0"
                )
            out.append((key, value))
    unknown = sorted(set(sec) - {"compaction", "gc_grace_seconds",
                                 "default_time_to_live"})
    if unknown:
        raise CassandraConfigError(
            f"cassandra config: 'schema.tables[{table}].options' has "
            f"unsupported keys: {unknown}"
        )
    return tuple(out)


def _parse_table(raw: Any, i: int) -> TableConfig:
    sec = _require_mapping(raw, f"schema.tables[{i}]")
    name = _check_identifier(
        _require_str(sec, "name", f"schema.tables[{i}]"),
        f"schema.tables[{i}].name")
    create = _require_bool(sec, "create_if_missing", f"schema.tables[{i}]")
    raw_columns = sec.get("columns")
    if not isinstance(raw_columns, list) or not raw_columns:
        raise CassandraConfigError(
            f"cassandra config: 'schema.tables[{i}].columns' must be a "
            "non-empty list"
        )
    columns = tuple(_parse_column(c, j, name) for j, c in enumerate(raw_columns))
    names = [c.name for c in columns]
    if len(set(names)) != len(names):
        raise CassandraConfigError(
            f"cassandra config: 'schema.tables[{name}].columns' names must "
            "be unique"
        )
    if not any(c.partition_key for c in columns):
        raise CassandraConfigError(
            f"cassandra config: table {name!r} needs at least one "
            "partition_key column"
        )
    options = _parse_options(sec.get("options"), name)
    return TableConfig(name=name, create_if_missing=create,
                       columns=columns, options=options)


def _required_columns(table: TableConfig, names: list) -> None:
    have = set(table.column_names())
    missing = [n for n in names if n not in have]
    if missing:
        raise CassandraConfigError(
            f"cassandra config: table {table.name!r} is missing required "
            f"columns: {missing}"
        )


def _build(raw: dict) -> CassandraConfig:
    for section in ("connection", "session", "schema", "storage",
                    "load", "retry", "error_handling"):
        if section not in raw:
            raise CassandraConfigError(
                f"cassandra config: missing required section: '{section}'"
            )

    conn = _require_mapping(raw["connection"], "connection")
    points = _parse_contact_points(conn.get("contact_points"))
    port = _require_int(conn, "port", "connection")
    if not 1 <= port <= 65535:
        raise CassandraConfigError(
            "cassandra config: 'connection.port' must be 1..65535"
        )
    local_dc = _require_str(conn, "local_dc", "connection")
    username = _optional_str(conn, "username", "connection")
    password_env = _check_env_name(
        _optional_str(conn, "password_env", "connection"),
        "connection.password_env")
    if bool(username) != bool(password_env):
        raise CassandraConfigError(
            "cassandra config: 'connection.username' and "
            "'connection.password_env' must be set together"
        )
    connect_timeout = _require_num(conn, "connect_timeout_seconds",
                                   "connection")
    request_timeout = _require_num(conn, "request_timeout_seconds",
                                   "connection")
    if connect_timeout <= 0 or request_timeout <= 0:
        raise CassandraConfigError(
            "cassandra config: connection timeouts must be > 0"
        )
    consistency = str(conn.get("consistency", "LOCAL_QUORUM") or
                      "LOCAL_QUORUM").strip().upper()
    if consistency not in ALLOWED_CONSISTENCY:
        raise CassandraConfigError(
            f"cassandra config: bad connection.consistency: "
            f"{conn.get('consistency')!r}"
        )

    sess = _require_mapping(raw["session"], "session")
    max_ops = _require_int(sess, "max_concurrent_operations", "session")
    if not 1 <= max_ops <= 4096:
        raise CassandraConfigError(
            "cassandra config: 'session.max_concurrent_operations' must be "
            "1..4096"
        )
    max_rps = _require_num(sess, "max_operations_per_second", "session")
    if max_rps < 0:
        raise CassandraConfigError(
            "cassandra config: 'session.max_operations_per_second' must be "
            ">= 0 (0 disables the rate limiter)"
        )
    acquire_timeout = _require_num(sess, "acquire_timeout_seconds", "session")
    if acquire_timeout <= 0:
        raise CassandraConfigError(
            "cassandra config: 'session.acquire_timeout_seconds' must be > 0"
        )

    schema_sec = _require_mapping(raw["schema"], "schema")
    keyspace = _check_identifier(
        _require_str(schema_sec, "keyspace", "schema"), "schema.keyspace")
    create_ks = _require_bool(schema_sec, "create_if_missing", "schema")
    strategy = _require_str(schema_sec, "replication_strategy", "schema")
    if strategy not in ALLOWED_REPLICATION_STRATEGIES:
        raise CassandraConfigError(
            f"cassandra config: bad schema.replication_strategy: {strategy!r}"
        )
    rf = _require_int(schema_sec, "replication_factor", "schema")
    if rf < 1:
        raise CassandraConfigError(
            "cassandra config: 'schema.replication_factor' must be >= 1"
        )
    durable = schema_sec.get("durable_writes", True)
    if not isinstance(durable, bool):
        raise CassandraConfigError(
            "cassandra config: 'schema.durable_writes' must be a bool"
        )
    raw_tables = schema_sec.get("tables")
    if not isinstance(raw_tables, list) or not raw_tables:
        raise CassandraConfigError(
            "cassandra config: 'schema.tables' must be a non-empty list"
        )
    tables = tuple(_parse_table(t, i) for i, t in enumerate(raw_tables))
    table_names = [t.name for t in tables]
    if len(set(table_names)) != len(table_names):
        raise CassandraConfigError(
            "cassandra config: 'schema.tables' names must be unique"
        )
    by_name = {t.name: t for t in tables}
    for role, required in (("telemetry_by_batch",
                            ["batch_id", "batch_index", "message_id",
                             "payload"]),
                           ("message_dedup", ["message_id", "batch_id"])):
        table = by_name.get(role)
        if table is None:
            raise CassandraConfigError(
                f"cassandra config: required table {role!r} is missing "
                "from schema.tables"
            )
        _required_columns(table, required)

    storage = _require_mapping(raw["storage"], "storage")
    batch_size = _require_int(storage, "batch_size", "storage")
    if not 1 <= batch_size <= 100000:
        raise CassandraConfigError(
            "cassandra config: 'storage.batch_size' must be 1..100000"
        )
    dedup_lwt = _require_bool(storage, "dedup_lwt", "storage")

    load_sec = _require_mapping(raw["load"], "load")
    fetch_batch = _require_int(load_sec, "fetch_page_size", "load")
    if not 1 <= fetch_batch <= 100000:
        raise CassandraConfigError(
            "cassandra config: 'load.fetch_page_size' must be 1..100000"
        )
    query_timeout = _require_num(load_sec, "query_timeout_seconds", "load")
    if query_timeout <= 0:
        raise CassandraConfigError(
            "cassandra config: 'load.query_timeout_seconds' must be > 0"
        )

    retry = _require_mapping(raw["retry"], "retry")
    max_attempts = _require_int(retry, "max_attempts", "retry")
    if not 0 <= max_attempts <= 10:
        raise CassandraConfigError(
            "cassandra config: 'retry.max_attempts' must be 0..10"
        )
    initial_delay = _require_int(retry, "initial_delay_ms", "retry")
    max_delay = _require_int(retry, "max_delay_ms", "retry")
    if initial_delay < 0 or max_delay < 0:
        raise CassandraConfigError(
            "cassandra config: retry delays must be >= 0"
        )
    if max_delay < initial_delay:
        raise CassandraConfigError(
            "cassandra config: 'retry.max_delay_ms' must be >= "
            "initial_delay_ms"
        )
    backoff = retry.get("backoff_multiplier")
    if not _is_num(backoff) or float(backoff) < 1.0:
        raise CassandraConfigError(
            "cassandra config: 'retry.backoff_multiplier' must be >= 1.0"
        )

    err = _require_mapping(raw["error_handling"], "error_handling")
    failure_policy = err.get("failure_policy")
    if failure_policy not in ALLOWED_FAILURE_POLICIES:
        raise CassandraConfigError(
            f"cassandra config: bad error_handling.failure_policy: "
            f"{failure_policy!r}"
        )
    allow_forward = _require_bool(err, "allow_forward_without_db",
                                  "error_handling")

    return CassandraConfig(
        connection=ConnectionConfig(
            contact_points=points, port=port, local_dc=local_dc,
            username=username, password_env=password_env,
            connect_timeout_seconds=connect_timeout,
            request_timeout_seconds=request_timeout,
            consistency=consistency,
        ),
        session=SessionConfig(
            max_concurrent_operations=max_ops,
            max_operations_per_second=float(max_rps),
            acquire_timeout_seconds=acquire_timeout,
        ),
        schema=SchemaConfig(
            keyspace=keyspace, create_if_missing=create_ks,
            replication_strategy=strategy, replication_factor=rf,
            durable_writes=durable, tables=tables,
        ),
        storage=StorageConfig(batch_size=batch_size, dedup_lwt=dedup_lwt),
        load=LoadConfig(fetch_page_size=fetch_batch,
                      query_timeout_seconds=query_timeout),
        retry=RetryConfig(max_attempts=max_attempts,
                          initial_delay_ms=initial_delay,
                          max_delay_ms=max_delay,
                          backoff_multiplier=float(backoff)),
        error_handling=ErrorHandlingConfig(
            failure_policy=failure_policy,
            allow_forward_without_db=allow_forward),
    )


class ConfigLoader:
    """Load and validate the cassandra JSON config."""

    @staticmethod
    def load(path: str | None = None,
             *,
             env_file: str | None = None) -> CassandraConfig:
        # Fill missing secrets from <repo-root>/.env (or env_file) first;
        # real exported variables always win and are never overwritten.
        _apply_dotenv(env_file)
        resolved = resolve_config_path(path)
        try:
            with open(resolved, "r", encoding="utf-8") as fh:
                raw_text = fh.read()
        except OSError as exc:
            raise CassandraConfigError(
                f"cassandra config unreadable: {resolved}: {exc}"
            ) from exc
        try:
            raw = json.loads(raw_text)
        except json.JSONDecodeError as exc:
            raise CassandraConfigError(
                f"cassandra config is not valid JSON: {resolved}: {exc}"
            ) from exc
        if not isinstance(raw, dict):
            raise CassandraConfigError(
                f"cassandra config must be a mapping: {resolved}"
            )
        config = _build(raw)

        # Secrets must exist in the environment (values are never stored
        # in JSON). An empty password_env means no authentication.
        env_name = config.connection.password_env
        if env_name and not os.environ.get(env_name):
            raise CassandraConfigError(
                f"cassandra config: secret env var '{env_name}' "
                f"(connection.password_env) is missing or empty"
            )
        return config
