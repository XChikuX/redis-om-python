"""Valkey server detection and the reply-shape shims it needs.

Valkey Search answers ``FT.SEARCH`` and ``FT.INFO`` with the *RESP2* wire
shapes even on a RESP3 connection, while Redis 8 answers with RESP3 maps.
redis-py picks its reply parser from the *client* option (``protocol``), not
from the server's actual answer, so a default redis-py >= 8 connection
negotiates RESP3 and then feeds Valkey's flat list to the RESP3 map parser
(``AttributeError: 'list' object has no attribute 'items'``).

Pinning such a connection to ``protocol=2`` makes redis-py use the RESP2
parsers, which match what Valkey actually sends.  Redis itself keeps its
default protocol: only Valkey is detected and downgraded.
"""

from __future__ import annotations

from typing import Any, Dict, Optional
from weakref import WeakKeyDictionary

__all__ = [
    "is_valkey",
    "clear_valkey_cache",
    "server_info",
]

# Per-client cache of the detected server flavour.  ``WeakKeyDictionary``
# keeps clients garbage-collectable, matching the other capability caches.
_valkey_cache: WeakKeyDictionary = WeakKeyDictionary()

_NOT_PROBED: Any = object()


def clear_valkey_cache() -> None:
    """Forget detected server flavours (used by tests)."""
    _valkey_cache.clear()


def _as_text(value: Any) -> Any:
    if isinstance(value, bytes):
        return value.decode("utf-8", "replace")
    return value


async def server_info(conn: Any) -> Dict[str, Any]:
    """Return the server's ``INFO server`` fields as a dict.

    Works on RESP2 and RESP3 replies: ``INFO`` answers with a flat
    ``[section, field, value, ...]`` list on RESP2 and with a map on RESP3.
    A server that denies ``INFO`` yields an empty dict rather than an error.
    """
    try:
        raw = await conn.execute_command("INFO", "server")
    except Exception:
        return {}
    if isinstance(raw, dict):
        return {
            _as_text(key): _as_text(value)
            for key, value in raw.items()
            if not isinstance(value, (list, tuple))
        }
    if isinstance(raw, (list, tuple)):
        fields: Dict[str, Any] = {}
        for item in raw:
            if isinstance(item, bytes):
                item = item.decode("utf-8", "replace")
            if not isinstance(item, str):
                continue
            if ":" not in item:
                continue
            key, _, value = item.partition(":")
            fields[key.strip()] = value.strip()
        return fields
    return {}


async def is_valkey(conn: Any) -> bool:
    """True when *conn* talks to a Valkey server.

    Detection reads ``INFO server`` and looks for the ``valkey_version``
    field, which Valkey exposes and Redis does not.  The result is cached
    per client.
    """
    cached = _valkey_cache.get(conn, _NOT_PROBED)
    if cached is not _NOT_PROBED:
        return bool(cached)
    info = await server_info(conn)
    result = "valkey_version" in info
    try:
        _valkey_cache[conn] = result
    except TypeError:  # pragma: no cover - unhashable client
        pass
    return result


async def is_valkey_optional(conn: Any) -> Optional[bool]:
    """``is_valkey`` that returns ``None`` when the server cannot be probed."""
    try:
        return await is_valkey(conn)
    except Exception:  # pragma: no cover - defensive
        return None
