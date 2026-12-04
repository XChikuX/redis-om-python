"""Runtime detection of the Valkey server flavour.

pyredis-om adapts Valkey's reply shapes automatically, so applications do
not need to branch on the server flavour for normal use. These helpers are
for code that wants to know *which* server it is talking to — feature
detection, diagnostics, or choosing between engine-specific behaviour.

Detection reads ``INFO server`` and looks for the ``valkey_version`` field,
which Valkey exposes and Redis does not. Never detect Valkey from
``redis_version``: Valkey masks it as a Redis version. Results are cached
per client instance; :func:`clear_valkey_cache` resets the cache.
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
    try:
        cached = _valkey_cache.get(conn, _NOT_PROBED)
    except TypeError:  # pragma: no cover - unhashable/unweakref-able client
        cached = _NOT_PROBED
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
