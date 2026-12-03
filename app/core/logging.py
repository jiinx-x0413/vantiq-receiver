"""Logging setup (Agent 1)."""

from __future__ import annotations

import logging
import sys

_configured = False


def setup_logging(level: str = "INFO") -> logging.Logger:
    """Configure root logging once (idempotent); return the `relay` logger.

    Per-request access logs (httpx client, uvicorn access) are capped at
    WARNING: at tens of batches/s they would drown the one-line operational
    summary. Pass level="DEBUG" to see them again.
    """
    global _configured
    parsed = getattr(logging, str(level).upper(), None)
    lvl = parsed if isinstance(parsed, int) else logging.INFO
    root = logging.getLogger()
    root.setLevel(lvl)
    if not _configured:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(
            logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s")
        )
        root.addHandler(handler)
        _configured = True
    else:
        for handler in root.handlers:
            handler.setLevel(lvl)
    for noisy in ("httpx", "httpcore", "uvicorn.access"):
        logging.getLogger(noisy).setLevel(
            logging.WARNING if lvl > logging.DEBUG else logging.DEBUG)
    logger = logging.getLogger("relay")
    logger.setLevel(lvl)
    return logger
