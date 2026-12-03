"""Key eviction protection via the ``BLESS`` command (Redis 8.12+).

Redis 8.12 added key "blessing": a blessed key is **skipped as an
eviction candidate** under every ``maxmemory-policy``, so critical data
survives memory pressure without pinning the whole dataset in memory.

The container command has four subcommands:

* **``BLESS SET key NO-EVICT``** — protect a key (idempotent, returns
  ``1`` the first time and ``0`` afterwards; errors if the key does not
  exist).
* **``BLESS CLEAR key NO-EVICT``** — remove protection (idempotent).
* **``BLESS GET key``** — list the key's active protection flags.
* **``BLESS SCAN cursor NO-EVICT [COUNT n]``** — iterate blessed keys,
  like ``SCAN`` but over the blessed set only.

Notes:

* ``NO-EVICT`` is currently the only supported flag.
* The flag persists across restarts, replicates like any other write,
  and is *not* carried by ``DUMP``/``RESTORE``.
* ``BLESS SET`` can fail with an out-of-memory error like any write;
  ``BLESS CLEAR`` never can, so protection can always be lifted to free
  eviction candidates.

Example::

    from aredis_om import BlessOps

    bless = BlessOps(db)
    await db.set("config:primary", "…")
    await bless.set("config:primary")      # → True (now protected)
    await bless.set("config:primary")      # → False (already set)
    await bless.get("config:primary")      # → ["NO-EVICT"]
    await bless.clear("config:primary")    # → True
"""

from typing import Any, List, Optional, Tuple

# Currently the only protection flag the server accepts.
NO_EVICT = "NO-EVICT"


class BlessOps:
    """Thin wrapper around the ``BLESS`` subcommands (Redis 8.12+)."""

    def __init__(self, db: Any):
        self._db = db

    # ── write ───────────────────────────────────────────────────────

    async def set(self, key: str, flag: str = NO_EVICT) -> bool:
        """``BLESS SET key NO-EVICT`` — protect ``key`` from eviction.

        The key must already exist, otherwise the server returns an
        ``ERR no such key`` error (raised as ``ResponseError``).

        Returns:
            ``True`` if the flag was added, ``False`` if the key
            already carried it (idempotent).
        """
        return bool(await self._db.execute_command("BLESS", "SET", key, flag))

    async def clear(self, key: str, flag: str = NO_EVICT) -> bool:
        """``BLESS CLEAR key NO-EVICT`` — remove eviction protection.

        Returns:
            ``True`` if the flag was removed, ``False`` if the key
            already had no flags (idempotent).
        """
        return bool(await self._db.execute_command("BLESS", "CLEAR", key, flag))

    # ── read ────────────────────────────────────────────────────────

    async def get(self, key: str) -> List[str]:
        """``BLESS GET key`` — the key's active protection flags.

        Returns an empty list for keys with no flags (or missing keys).
        """
        raw = await self._db.execute_command("BLESS", "GET", key)
        if raw is None:
            return []
        if isinstance(raw, (bytes, bytearray)):
            return [raw.decode("utf-8")]
        return [
            x.decode("utf-8") if isinstance(x, (bytes, bytearray)) else str(x)
            for x in raw
        ]

    async def scan(
        self,
        cursor: int = 0,
        flag: str = NO_EVICT,
        count: Optional[int] = None,
    ) -> Tuple[int, List[str]]:
        """``BLESS SCAN cursor NO-EVICT [COUNT n]`` — iterate blessed keys.

        Like ``SCAN``: pass the returned cursor back until it is ``0``.

        Args:
            cursor: Cursor from the previous call (``0`` to start).
            flag: The protection flag to scan for.
            count: Hint for keys per call (server-side hint, like
                ``SCAN COUNT``).

        Returns:
            ``(next_cursor, keys)`` — ``next_cursor`` is ``0`` when the
            iteration is complete.
        """
        args: list = ["BLESS", "SCAN", int(cursor), flag]
        if count is not None:
            args.extend(["COUNT", int(count)])
        raw = await self._db.execute_command(*args)
        if not raw:
            return 0, []
        next_cursor = _to_int(raw[0])
        keys_raw = raw[1] if len(raw) > 1 else []
        keys = [
            k.decode("utf-8") if isinstance(k, (bytes, bytearray)) else str(k)
            for k in keys_raw or []
        ]
        return next_cursor, keys


# ── helpers ──────────────────────────────────────────────────────────────


def _to_int(x: Any) -> int:
    if isinstance(x, (bytes, bytearray)):
        return int(x.decode("utf-8"))
    return int(x)


# ── capability probe ─────────────────────────────────────────────────────


async def has_bless(db: Any) -> bool:
    """Return ``True`` if the server supports ``BLESS`` (Redis 8.12+)."""
    try:
        info = await db.execute_command("COMMAND", "INFO", "bless")
        return bool(info and all(info))
    except Exception:
        return False
