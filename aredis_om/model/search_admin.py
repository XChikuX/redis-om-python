"""Search-index alias inspection utilities (RediSearch 8.10+).

``FT.ALIASLIST <index>`` returns every alias that points at the given
physical index — the reverse direction of ``FT.ALIASADD``. pyredis-om's
migrator versions physical index names (``alias__v<hash>``) and swaps
the alias via ``FT.ALIASUPDATE``; this helper closes the loop by making
alias fan-out inspectable at runtime (health checks, blue/green audits,
"which aliases still point at the old index?").

Example::

    from aredis_om import list_index_aliases, has_ft_aliaslist

    if await has_ft_aliaslist(db):
        aliases = await list_index_aliases(db, "products__v3f2a91c0")
        # → ["products", "products-readonly"]

``FT._LIST`` (all index names) remains available via
``db.execute_command("FT._LIST")``.
"""

from typing import Any, List

# redis-py gained an ``aliaslist`` binding on the search commands only in
# recent 8.x releases, and the project's supported redis-py floor
# (7.4.1) predates it — always go through execute_command.

ALIASLIST_CMD = "FT.ALIASLIST"


async def list_index_aliases(db: Any, index_name: str) -> List[str]:
    """Return all aliases pointing at *index_name* (RediSearch 8.10+).

    Args:
        db: Active Redis client (search module required).
        index_name: The physical index name to inspect.

    Returns:
        Alias names pointing at the index. An index with no aliases
        yields an empty list.

    Raises:
        ``redis.exceptions.ResponseError``: When the search module is
            missing or the server predates ``FT.ALIASLIST`` — gate with
            :func:`has_ft_aliaslist` when the server version is unknown.
    """
    raw = await db.execute_command(ALIASLIST_CMD, index_name)
    if raw is None:
        return []
    if isinstance(raw, (bytes, bytearray, str)):
        # Unexpected scalar reply — treat as a single alias.
        if isinstance(raw, (bytes, bytearray)):
            return [raw.decode("utf-8")]
        return [raw]
    return list(raw)


async def has_ft_aliaslist(db: Any) -> bool:
    """Return ``True`` if the server's search module supports
    ``FT.ALIASLIST``.

    Uses ``COMMAND INFO ft.aliaslist``; replies for unknown commands
    surface as parser errors or nil entries, which are treated as
    "unsupported" (also covers servers without the search module).
    """
    try:
        info = await db.execute_command("COMMAND", "INFO", "ft.aliaslist")
        return bool(info and all(info))
    except Exception:
        return False
