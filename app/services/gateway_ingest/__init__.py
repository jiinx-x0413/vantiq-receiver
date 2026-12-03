"""Gateway ingest package: edge adapters -> GatewayIngressService -> transport."""

from app.services.gateway_ingest.ingress_service import (
    GatewayIngressService,
    SourceAdapter,
)
from app.services.gateway_ingest.types import RawGatewayMessage

__all__ = ["GatewayIngressService", "SourceAdapter", "RawGatewayMessage"]
