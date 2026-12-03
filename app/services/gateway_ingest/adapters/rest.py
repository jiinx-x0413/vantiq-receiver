"""REST ingest adapter — framing-only thin shim.

Real HTTP boundary lives in gateway router; this class is the
programmatic entry point (tests / composition) mapping
(equipment_id, body, dialect_header) -> RawGatewayMessage -> submit().
BackpressureFull is never swallowed here — it propagates so the
router can map it to 429.
"""

import time
from typing import Any, Awaitable, Callable


class RestIngestAdapter:
    """Shim: no socket, start/stop are no-ops (router already mounted)."""

    def __init__(self, *args: Any) -> None:
        """Accept both RestIngestAdapter(submit) and RestIngestAdapter(client, submit).

        Other adapters use (client/consumer, submit); tolerate either shape
        so composition can pass an unused first arg.
        """
        if len(args) == 1:
            submit = args[0]
        elif len(args) == 2:
            submit = args[1]
        else:
            raise TypeError(
                "RestIngestAdapter expects (submit) or (client, submit), "
                f"got {len(args)} args"
            )
        self._submit: Callable[[Any], Awaitable[None]] = submit

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        return None

    async def handle_post(
        self,
        equipment_id: str,
        body: bytes,
        dialect_header: Any | None = None,
    ) -> None:
        from app.services.gateway_ingest.types import RawGatewayMessage

        dialect = (dialect_header or "opcua_json") if isinstance(
            dialect_header, (str, type(None))
        ) else str(dialect_header)
        if not dialect:
            dialect = "opcua_json"
        raw = RawGatewayMessage(
            dialect=dialect,
            equipment_id_hint=equipment_id,
            received_at_ms=int(time.time() * 1000),
            payload=body,
            protocol="rest",
        )
        await self._submit(raw)
