"""Fast JSON codec: orjson when present, stdlib fallback.

Single owner for JSON encode/decode on hot paths (gateway parse,
batch sizing, ingest payload). Behavior matches stdlib: UTF-8 bytes
out, NaN rejected, datetimes not expected (callers pass plain types).
"""

from __future__ import annotations

from typing import Any

try:
    import orjson as _orjson
except ImportError:
    _orjson = None

import json as _stdlib


def loads(data: bytes | str | bytearray) -> Any:
    """Parse JSON bytes/str. Raises on invalid input like stdlib."""
    if _orjson is not None:
        if isinstance(data, str):
            data = data.encode("utf-8")
        return _orjson.loads(data)
    if isinstance(data, (bytes, bytearray)):
        data = bytes(data).decode("utf-8")
    return _stdlib.loads(data)


def dumps_bytes(obj: Any) -> bytes:
    """Encode to UTF-8 JSON bytes. Raises on NaN/unserializable."""
    if _orjson is not None:
        return _orjson.dumps(obj)
    return _stdlib.dumps(obj, ensure_ascii=False).encode("utf-8")


def dumps_str(obj: Any) -> str:
    """Encode to JSON str. Raises on NaN/unserializable."""
    if _orjson is not None:
        return _orjson.dumps(obj).decode("utf-8")
    return _stdlib.dumps(obj, ensure_ascii=False)
