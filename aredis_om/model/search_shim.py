"""Reply-shape shim that lets redis-py parse Valkey Search replies.

Redis 8 answers ``FT.SEARCH`` / ``FT.AGGREGATE`` / ``FT.INFO`` with RESP3
maps, Valkey Search answers them with the RESP2 flat shapes *even on a RESP3
connection*.  redis-py selects its reply parser from the *client* option
(``protocol``), not from the shape the server actually sent, so a default
redis-py >= 8 connection hands Valkey's flat list to the RESP3 map parser and
raises ``AttributeError: 'list' object has no attribute 'items'``.

The shim replaces the ``ft()`` factory of a client so the ``Search`` objects
it hands out reshape a RESP2-shaped reply into the RESP3 map shape *before*
redis-py's parser sees it.  The reshape only happens when the client is in
RESP3 mode: RESP2 clients keep the flat shape their parser expects, and
Redis 8's RESP3 maps are passed through untouched.
"""

from __future__ import annotations

from typing import Any, Type

import redis.commands.search as _redis_search
from redis.commands.search.commands import (
    AGGREGATE_CMD,
    CURSOR_CMD,
    HYBRID_CMD,
    INFO_CMD,
    SEARCH_CMD,
)

from .resp3_shim import (
    resp2_aggregate_to_resp3,
    resp2_info_to_resp3,
    resp2_search_to_resp3,
)

_SearchBase: Type[Any] = _redis_search.Search
_AsyncSearchBase: Type[Any] = getattr(
    _redis_search, "AsyncSearch", _redis_search.Search
)

__all__ = [
    "AsyncShapeAwareSearch",
    "ShapeAwareSearch",
    "shape_aware_client",
]

_SEARCH_COMMANDS = frozenset({SEARCH_CMD, HYBRID_CMD})
_AGGREGATE_COMMANDS = frozenset({AGGREGATE_CMD, CURSOR_CMD})


def _client_is_resp3(client: Any) -> bool:
    """True when redis-py would parse replies for *client* as RESP3."""
    try:
        from redis.commands.helpers import get_protocol_version
        from redis.utils import check_protocol_version
    except Exception:  # pragma: no cover - redis-py always provides these
        return False
    try:
        protocol = get_protocol_version(client)
    except Exception:  # pragma: no cover - defensive
        return False
    return check_protocol_version(protocol, 3)


def _reshape(command: str, res: Any, client: Any) -> Any:
    """Return *res* reshaped into the shape the client's parser expects."""
    if not isinstance(res, (list, tuple)) or not _client_is_resp3(client):
        return res
    if command in _SEARCH_COMMANDS:
        converted = resp2_search_to_resp3(res)
    elif command in _AGGREGATE_COMMANDS:
        converted = resp2_aggregate_to_resp3(res)
    elif command == INFO_CMD:
        converted = resp2_info_to_resp3(res)
    else:
        return res
    if converted is None:
        return res
    return converted


class _ShapeAwareMixin:
    """Shared reply reshaping for the sync and async search wrappers."""

    def _parse_results(self, cmd, res, **kwargs):  # type: ignore[no-untyped-def]
        return super()._parse_results(cmd, _reshape(cmd, res, self.client), **kwargs)


class ShapeAwareSearch(_ShapeAwareMixin, _SearchBase):
    """``redis.commands.search.Search`` that tolerates RESP2-shaped replies."""


class AsyncShapeAwareSearch(_ShapeAwareMixin, _AsyncSearchBase):
    """``redis.commands.search.AsyncSearch`` that tolerates RESP2-shaped replies."""


def _is_async_client(client: Any) -> bool:
    return isinstance(client, _AsyncSearchBase) or (
        getattr(type(client), "__module__", "").startswith("redis.asyncio")
    )


def shape_aware_client(client: Any) -> Any:
    """Return a client whose ``ft()`` yields reply-shape aware search objects.

    The client keeps its type and connection: only the ``ft()`` factory is
    replaced, so ``isinstance`` checks (redisvl inspects the client flavour)
    keep working.  The client is modified in place and returned.
    """
    if client is None or getattr(client, "_om_shape_aware", False):
        return client

    search_cls = AsyncShapeAwareSearch if _is_async_client(client) else ShapeAwareSearch

    def ft(index_name: str = "idx"):  # type: ignore[no-untyped-def]
        return search_cls(client=client, index_name=index_name)

    try:
        client.ft = ft  # type: ignore[method-assign]
        client._om_shape_aware = True  # type: ignore[attr-defined]
    except Exception:  # pragma: no cover - exotic clients are passed through
        return client
    return client
