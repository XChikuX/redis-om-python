"""Cluster administration: ``CLUSTER SLOT-STATS`` and ``CLUSTER MIGRATION``.

* ``CLUSTER SLOT-STATS`` (Redis 8.2+) reports per-slot counters for the slots
  a shard owns. This wrapper fans the command out to every primary so callers
  get a cluster-wide view.
* ``CLUSTER MIGRATION`` (Redis 8.4+) starts, monitors and cancels atomic slot
  migrations: ``IMPORT``, ``STATUS [ID <task-id> | ALL]`` and
  ``CANCEL [ID <task-id> | ALL]``.

Both require cluster mode. On a ``RedisCluster`` client the commands are
addressed to explicit nodes: they carry no key, so redis-py cannot route them
by slot, and they are absent from redis-py's own ``CLUSTER`` routing table.

Example::

    from aredis_om import ClusterAdmin

    admin = ClusterAdmin(db)
    stats = await admin.slot_stats(order_by="key-count", desc=True, limit=5)
    for s in stats:
        print(f"slot {s['slot']} on {s['node']}: {s['key-count']} keys")
"""

from __future__ import annotations

from typing import Any, Optional


def _str(x: Any) -> str:
    if isinstance(x, (bytes, bytearray)):
        return x.decode("utf-8")
    return str(x)


def _num(x: Any) -> int:
    if isinstance(x, (bytes, bytearray)):
        return int(x.decode("utf-8"))
    return int(x)


def _is_cluster_client(db: Any) -> bool:
    return hasattr(db, "get_primaries") and hasattr(db, "get_default_node")


async def _run(db: Any, *args: Any, targets: Optional[list] = None) -> list:
    """Run ``args`` on each of ``targets`` (the default node when omitted).

    Returns ``(node, reply)`` pairs. Explicit node targets bypass redis-py's
    slot routing, which rejects keyless commands.
    """
    if not _is_cluster_client(db):
        return [(None, await db.execute_command(*args))]
    await _init(db)
    nodes = list(targets) if targets else [db.get_default_node()]
    return [(n, await db.execute_command(*args, target_nodes=[n])) for n in nodes]


def _primaries(db: Any) -> list:
    return db.get_primaries() if _is_cluster_client(db) else []


async def _init(db: Any) -> None:
    """Make node lookups valid: async RedisCluster connects on first command."""
    initialize = getattr(db, "initialize", None)
    if initialize is not None:
        await initialize()


async def _node_id(db: Any, node: Any) -> str:
    return _str((await _run(db, "CLUSTER", "MYID", targets=[node]))[0][1])


async def _slot_owner_id(db: Any, slot: int) -> Optional[str]:
    _, shards = (await _run(db, "CLUSTER", "SHARDS"))[0]
    for shard in shards or []:
        if not isinstance(shard, dict):
            continue
        ranges = shard.get("slots", [])
        for start, end in zip(ranges[::2], ranges[1::2]):
            if start <= slot <= end:
                for node in shard.get("nodes", []):
                    if node.get("role") == "master":
                        return node.get("id")
    return None


class ClusterAdmin:
    """Wrapper around the cluster admin commands added in Redis 8.2+.

    Pass a ``RedisCluster`` client to get cluster-wide behaviour. With a
    standalone client the commands raise ``ResponseError``.
    """

    def __init__(self, db: Any):
        self._db = db

    # ── CLUSTER SLOT-STATS ──────────────────────────────────────────────

    async def slot_stats(
        self,
        *,
        order_by: Optional[str] = None,
        desc: bool = False,
        limit: Optional[int] = None,
        slot_range: Optional[tuple[int, int]] = None,
    ) -> list[dict]:
        """``CLUSTER SLOT-STATS <SLOTSRANGE s e | ORDERBY metric [LIMIT n] [ASC|DESC]>``.

        Args:
            order_by: Metric to sort by, cluster-wide. Only ``key-count`` is
                accepted unless the server started with
                ``cluster-slot-stats-enabled yes``.
            desc: Sort descending. Only used with ``order_by``.
            limit: Keep at most ``n`` slots. Only used with ``order_by``.
            slot_range: Inclusive ``(start, end)`` range. Mutually exclusive
                with ``order_by``.

        Returns:
            One dict per slot: ``slot``, ``node`` (primary name, ``None`` on a
            standalone client) plus the server's counters (``key-count`` and,
            when enabled, ``cpu-usec``, ``memory-bytes``, ``network-bytes-in``,
            ``network-bytes-out``).
        """
        if order_by is not None and slot_range is not None:
            raise ValueError("order_by and slot_range are mutually exclusive")
        args: list = ["CLUSTER", "SLOT-STATS"]
        if slot_range is not None:
            args += ["SLOTSRANGE", int(slot_range[0]), int(slot_range[1])]
        elif order_by is not None:
            args += ["ORDERBY", order_by]
            if limit is not None:
                args += ["LIMIT", int(limit)]
            if desc:
                args.append("DESC")
        else:
            raise ValueError("slot_stats() needs order_by or slot_range")

        rows: list[dict] = []
        await _init(self._db)
        for node, reply in await _run(self._db, *args, targets=_primaries(self._db)):
            rows.extend(_parse_slot_stats(reply, node.name if node else None))
        if order_by is None:
            return rows
        rows.sort(key=lambda r: (r.get(order_by, 0), r["slot"]), reverse=desc)
        return rows[:limit] if limit is not None else rows

    # ── CLUSTER MIGRATION ───────────────────────────────────────────────

    async def migration_import(
        self, start: int, end: int, *more: int, node: Any = None
    ) -> str:
        """``CLUSTER MIGRATION IMPORT s e [s e ...]``; returns the new task id.

        ``IMPORT`` runs on the destination. ``node`` is that primary (a
        ``ClusterNode``); when omitted, the first primary that does not own
        ``start`` is chosen.
        """
        if len(more) % 2:
            raise ValueError("slot ranges must be (start, end) pairs")
        dest = node
        if dest is None and _is_cluster_client(self._db):
            dest = await self._import_dest(start)
        args: list = [
            "CLUSTER",
            "MIGRATION",
            "IMPORT",
            *[_num(s) for s in (start, end, *more)],
        ]
        _, reply = (await _run(self._db, *args, targets=[dest] if dest else None))[0]
        return _str(reply)

    async def _import_dest(self, slot: int) -> Any:
        await _init(self._db)
        owner_id = await _slot_owner_id(self._db, slot)
        if owner_id is None:
            raise ValueError(f"cannot determine the owner of slot {slot}")
        for primary in self._db.get_primaries():
            if await _node_id(self._db, primary) != owner_id:
                return primary
        raise ValueError(f"no primary can import slot {slot}")

    async def migration_status(
        self, task_id: Optional[str] = None, *, all: bool = False
    ) -> list[dict]:
        """``CLUSTER MIGRATION STATUS [ID <task-id> | ALL]`` as a list of task dicts."""
        if task_id and all:
            raise ValueError("pass either task_id or all=True, not both")
        args: list = ["CLUSTER", "MIGRATION", "STATUS"]
        args += ["ID", task_id] if task_id else ["ALL"]
        _, reply = (await _run(self._db, *args))[0]
        return _parse_migration_tasks(reply)

    async def migration_cancel(
        self, task_id: Optional[str] = None, *, all: bool = False
    ) -> int:
        """``CLUSTER MIGRATION CANCEL [ID <task-id> | ALL]``; returns tasks cancelled."""
        if task_id and all:
            raise ValueError("pass either task_id or all=True, not both")
        args: list = ["CLUSTER", "MIGRATION", "CANCEL"]
        args += ["ID", task_id] if task_id else ["ALL"]
        _, reply = (await _run(self._db, *args))[0]
        return _num(reply)

    # ── capability probes ───────────────────────────────────────────────

    async def is_cluster_mode(self) -> bool:
        """Return ``True`` if the server is running in cluster mode."""
        return await is_cluster_mode(self._db)

    async def has_slot_stats(self) -> bool:
        """Return ``True`` if ``CLUSTER SLOT-STATS`` is available (Redis 8.2+)."""
        return await has_slot_stats(self._db)

    async def has_migration(self) -> bool:
        """Return ``True`` if ``CLUSTER MIGRATION`` is available (Redis 8.4+)."""
        return await has_migration(self._db)


# ── standalone helpers ──────────────────────────────────────────────────


async def is_cluster_mode(db: Any) -> bool:
    """Return ``True`` if the server is in cluster mode."""
    try:
        _, reply = (await _run(db, "CLUSTER", "INFO"))[0]
    except Exception:
        return False
    return "cluster_state:" in _str(reply)


async def has_slot_stats(db: Any) -> bool:
    """Return ``True`` if ``CLUSTER SLOT-STATS`` is available (Redis 8.2+ cluster)."""
    if not await is_cluster_mode(db):
        return False
    try:
        await _run(db, "CLUSTER", "SLOT-STATS", "SLOTSRANGE", "0", "0")
    except Exception:
        return False
    return True


async def has_migration(db: Any) -> bool:
    """Return ``True`` if ``CLUSTER MIGRATION`` is available (Redis 8.4+ cluster)."""
    if not await is_cluster_mode(db):
        return False
    try:
        await _run(db, "CLUSTER", "MIGRATION", "STATUS", "ALL")
    except Exception:
        return False
    return True


# ── response parsing ────────────────────────────────────────────────────


def _pairs_to_dict(raw: Any) -> dict:
    """Flatten a flat ``[k1, v1, k2, v2, ...]`` reply to a dict."""
    if raw is None:
        return {}
    if isinstance(raw, dict):
        return dict(raw)
    out: dict = {}
    items = list(raw)
    for i in range(0, len(items) - 1, 2):
        out[_str(items[i])] = items[i + 1]
    return out


def _parse_slot_stats(raw: Any, node: Optional[str] = None) -> list[dict]:
    """Normalise a ``CLUSTER SLOT-STATS`` reply to ``list[dict]``.

    The server answers ``[[slot, stats], ...]`` where ``stats`` is a map on
    RESP3 and flat pairs on RESP2.
    """
    if raw is None:
        return []
    if isinstance(raw, dict):
        raw = list(raw.items())
    rows: list[dict] = []
    for entry in raw:
        if not isinstance(entry, (list, tuple)) or len(entry) != 2:
            continue
        slot, stats = entry
        row = {"slot": _num(slot), "node": node}
        row.update(_pairs_to_dict(stats))
        rows.append(row)
    return rows


def _parse_migration_tasks(raw: Any) -> list[dict]:
    """Normalise ``CLUSTER MIGRATION STATUS`` to a list of task dicts."""
    if raw is None:
        return []
    if isinstance(raw, dict):
        return [dict(raw)]
    if not raw:
        return []
    if all(isinstance(t, dict) for t in raw):
        return [dict(t) for t in raw]
    return [_pairs_to_dict(t) for t in raw]
