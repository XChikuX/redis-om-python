"""Set operations without materialisation (Redis 8.10+) and ``SADDEX``
(Redis 8.12+).

Redis 8.10 added cardinality-only variants of the classic set algebra
commands. ``SUNIONCARD`` and ``SDIFFCARD`` count the members of a union
or difference **without creating a temporary result set**, which keeps
hot paths (permissions checks, feed merging, AB-test bucketing) free of
write amplification and key churn.

``SUNIONCARD`` accepts an ``APPROX`` hint (the server may use an
approximation for very large sets) and a ``LIMIT`` to stop counting
early; ``SDIFFCARD`` accepts ``LIMIT`` as well.

Redis 8.12 added ``SADDEX`` — ``SADD`` with per-add expiration and
existence conditions:

* ``MNX`` — only add members that do **not** already exist.
* ``MXX`` — only add members that **already** exist.
* ``EX``/``PX``/``EXAT``/``PXAT``/``KEEPTTL`` — TTL semantics per add
  (mirrors ``SET``'s expiration options).
* ``MEMBERS n member ...`` — explicit member count, members after it.

``SADDEX`` returns ``1`` when at least one member was added, updated or
deleted, and ``0`` when nothing changed (including a failed ``MNX`` /
``MXX`` condition).

Example — permission checks without temp keys::

    from aredis_om import SetOps

    ops = SetOps(db)
    allowed = await ops.sunion_card("group:admins", "group:ops")
    if not await ops.sdiff_card("user:bob:roles", "guest-roles", limit=1):
        ...

Example — expiring set members (Redis 8.12+)::

    added = await ops.saddex(
        "sessions:today", "alice", "bob", ex=3600, condition="NX",
    )
    # → True (alice/bob added with a 1-hour TTL)

    # Complement with per-member reads via SetMemberTTL (Redis 8.12+).
"""

from typing import Any, List, Optional, Union

# redis-py (8.1.0, and everything in this project's supported range) has
# no high-level bindings for SUNIONCARD / SDIFFCARD / SADDEX, so every
# call goes through execute_command.

_VALID_SADDEX_CONDITIONS = ("MNX", "MXX")


class SetOps:
    """Wrapper around ``SUNIONCARD``/``SDIFFCARD`` (Redis 8.10+) and
    ``SADDEX`` (Redis 8.12+).

    Each method issues one round trip and returns the parsed result.
    """

    def __init__(self, db: Any):
        self._db = db

    # ── cardinality-only algebra (8.10+) ────────────────────────────

    async def sunion_card(
        self,
        *keys: str,
        approx: bool = False,
        limit: Optional[int] = None,
    ) -> int:
        """``SUNIONCARD numkeys key... [APPROX] [LIMIT n]`` — number of
        members in the union of *keys*, without materialising it.

        Args:
            keys: Two or more set keys.
            approx: Allow the server to approximate (may be cheaper for
                very large sets).
            limit: Stop counting once the union reaches this size.
        """
        if len(keys) < 2:
            raise ValueError("sunion_card requires at least two keys")
        args: List[Union[str, int]] = ["SUNIONCARD", len(keys), *keys]
        if approx:
            args.append("APPROX")
        if limit is not None:
            args += ["LIMIT", int(limit)]
        return int(await self._db.execute_command(*args))

    async def sdiff_card(self, *keys: str, limit: Optional[int] = None) -> int:
        """``SDIFFCARD numkeys key... [LIMIT n]`` — number of members in
        ``keys[0]`` minus all successive keys, without materialising it.

        Args:
            keys: Two or more set keys; the first is the minuend.
            limit: Stop counting once the difference reaches this size.
        """
        if len(keys) < 2:
            raise ValueError("sdiff_card requires at least two keys")
        args: List[Union[str, int]] = ["SDIFFCARD", len(keys), *keys]
        if limit is not None:
            args += ["LIMIT", int(limit)]
        return int(await self._db.execute_command(*args))

    # ── SADD with expiration (8.12+) ────────────────────────────────

    async def saddex(
        self,
        key: str,
        *members: str,
        condition: Optional[str] = None,
        ex: Optional[int] = None,
        px: Optional[int] = None,
        exat: Optional[int] = None,
        pxat: Optional[int] = None,
        keepttl: bool = False,
    ) -> bool:
        """``SADDEX key [MNX|MXX] [EX s|PX ms|EXAT ts|PXAT ts|KEEPTTL]
        MEMBERS n member ...`` — add members with optional expiration.

        Args:
            key: The set key.
            members: One or more member names.
            condition: ``"MNX"`` (add only members that do not exist
                yet) or ``"MXX"`` (only members that already exist).
            ex: Expiration in seconds.
            px: Expiration in milliseconds.
            exat: Absolute expiry as a Unix timestamp (seconds).
            pxat: Absolute expiry as a Unix timestamp (milliseconds).
            keepttl: Retain the members' existing TTLs.

        Returns:
            ``True`` when at least one member was added, updated or
            deleted; ``False`` when nothing changed (e.g. a failed
            ``MNX``/``MXX`` condition).

        Raises:
            ValueError: On conflicting expiration options or an unknown
                condition.
        """
        if not members:
            raise ValueError("saddex requires at least one member")
        conditions = [opt for opt in (ex, px, exat, pxat) if opt is not None]
        if len(conditions) > 1 or (conditions and keepttl):
            raise ValueError(
                "saddex accepts at most one expiration option "
                "(ex, px, exat, pxat, keepttl)"
            )
        args: List[Any] = ["SADDEX", key]
        if condition is not None:
            condition = str(condition).upper()
            if condition not in _VALID_SADDEX_CONDITIONS:
                raise ValueError(
                    f"condition must be one of {_VALID_SADDEX_CONDITIONS}, "
                    f"got {condition!r}"
                )
            args.append(condition)
        if ex is not None:
            args += ["EX", int(ex)]
        elif px is not None:
            args += ["PX", int(px)]
        elif exat is not None:
            args += ["EXAT", int(exat)]
        elif pxat is not None:
            args += ["PXAT", int(pxat)]
        elif keepttl:
            args.append("KEEPTTL")
        args += ["MEMBERS", len(members), *members]
        result = await self._db.execute_command(*args)
        return int(result) == 1


# ── capability probe ─────────────────────────────────────────────────────


async def has_saddex(db: Any) -> bool:
    """Return ``True`` if the server supports ``SADDEX`` (8.12+).

    Uses ``COMMAND INFO saddex``; replies for unknown commands surface
    as parser errors or nil entries, which are treated as "unsupported".
    """
    try:
        info = await db.execute_command("COMMAND", "INFO", "saddex")
        return bool(info and all(info))
    except Exception:
        return False
