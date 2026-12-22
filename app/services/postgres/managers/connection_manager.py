"""ConnectionManager: server reachability check with redacted errors."""

from __future__ import annotations

import asyncio
import os
from typing import Any

from app.services.postgres.config.config_loader import PostgresConfig
from app.services.postgres.exceptions import (
    PostgresConnectionError,
    PostgresError,
    QueryTimeoutError,
)


def _redact(text: str, secrets: list[str]) -> str:
    for secret in secrets:
        if secret:
            text = text.replace(secret, "***")
    return text


class ConnectionManager:
    """Probes server reachability with SELECT 1; never leaks secrets."""

    def __init__(self, client: Any, config: PostgresConfig) -> None:
        self._client = client
        self._config = config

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

    async def check(self, timeout: float | None = None) -> bool:
        budget = timeout if timeout is not None else (
            self._config.connection.connect_timeout_seconds
        )
        try:
            # Outer bound owns the budget even for clients that ignore the
            # per-call timeout; inner mapping still classifies slow queries.
            result = await asyncio.wait_for(
                self._client.fetchval("SELECT 1", timeout=budget), timeout=budget
            )
        except asyncio.TimeoutError as exc:
            raise PostgresConnectionError(
                f"postgres connection timeout after {budget}s: "
                f"{self._config.connection.host}:{self._config.connection.port}"
            ) from exc
        except PostgresConnectionError:
            raise
        except QueryTimeoutError as exc:
            raise PostgresConnectionError(
                f"postgres connection timeout after {budget}s: "
                f"{self._config.connection.host}:{self._config.connection.port}"
            ) from exc
        except PostgresError:
            raise
        except Exception as exc:
            raise PostgresConnectionError(
                f"postgres connection failed: "
                f"{self._config.connection.host}:{self._config.connection.port}: "
                f"{_redact(str(exc), self._secrets())}"
            ) from exc
        return result == 1
