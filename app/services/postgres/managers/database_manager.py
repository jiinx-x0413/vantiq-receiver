"""DatabaseManager: existence check + conditional CREATE via admin path.

Rules (HANDOFF_02):
- The service account is never used for CREATE DATABASE; only the admin
  connection (admin_database/admin_username/admin_password_env) is.
- CREATE DATABASE runs outside any transaction block (asyncpg plain
  execute auto-commits; the internal admin interface requires
  in_transaction=False so fakes and real drivers agree).
- Concurrent creates racing on the same name converge: a
  duplicate_database error is treated as "exists".
- Database names are validated identifiers before any I/O.
"""

from __future__ import annotations

import os
import re
from typing import Any, Callable

from app.services.postgres.config.config_loader import PostgresConfig
from app.services.postgres.exceptions import (
    DatabaseCreationError,
    DatabaseMissingError,
    PostgresConfigError,
)

_DB_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")

_EXISTS_SQL = "SELECT 1 FROM pg_database WHERE datname=$1"


def _redact(text: str, secrets: list[str]) -> str:
    for secret in secrets:
        if secret:
            text = text.replace(secret, "***")
    return text


class DatabaseManager:
    """Ensures the target database exists, creating it when configured."""

    def __init__(
        self,
        config: PostgresConfig,
        admin_client_factory: Callable[[], Any],
    ) -> None:
        self._config = config
        self._admin_client_factory = admin_client_factory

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

    def _checked_db_name(self) -> str:
        name = self._config.connection.database
        if not isinstance(name, str) or not _DB_NAME_RE.match(name):
            raise PostgresConfigError(
                f"postgres config: 'connection.database' is not a safe "
                f"identifier: {name!r}"
            )
        return name

    async def _admin_conn(self) -> Any:
        made = self._admin_client_factory()
        if hasattr(made, "__await__"):
            made = await made
        return made

    @staticmethod
    async def _close_quietly(conn: Any) -> None:
        for attr in ("aclose", "close"):
            closer = getattr(conn, attr, None)
            if callable(closer):
                try:
                    result = closer()
                    if hasattr(result, "__await__"):
                        await result
                except Exception:
                    pass
                return

    async def ensure_database(self) -> str:
        """Return 'exists' or 'created'; never uses the service account."""
        db_name = self._checked_db_name()
        conn = await self._admin_conn()
        try:
            exists = await conn.fetchval(_EXISTS_SQL, db_name)
            if exists:
                return "exists"
            if not self._config.connection.create_database_if_missing:
                raise DatabaseMissingError(
                    f'postgres database "{db_name}" does not exist '
                    f"(create_database_if_missing is false)"
                )
            try:
                await conn.execute(f'CREATE DATABASE "{db_name}"',
                                   in_transaction=False)
            except Exception as exc:
                message = str(exc)
                lowered = message.lower()
                if "duplicate_database" in lowered or "already exists" in lowered:
                    return "exists"  # lost the race safely
                if ("insufficient_privilege" in lowered
                        or "permission denied" in lowered):
                    raise DatabaseCreationError(
                        f'postgres: permission denied creating database '
                        f'"{db_name}" (grant CREATEDB to the admin role): '
                        f"{_redact(message, self._secrets())}"
                    ) from exc
                raise DatabaseCreationError(
                    f'postgres: failed creating database "{db_name}": '
                    f"{_redact(message, self._secrets())}"
                ) from exc
            return "created"
        finally:
            await self._close_quietly(conn)
