"""Per-member TTL for Redis Sets (Redis 8.12+).

Redis 8.12 added expiration for individual **set members**. The command
family mirrors the hash field TTL commands introduced in 7.4:

* **``SEXPIRE``/``SPEXPIRE``** — set a relative TTL (seconds / ms).
* **``SEXPIREAT``/``SPEXPIREAT``** — set an absolute Unix timestamp.
* **``STTL``/``SPTTL``** — remaining TTL (seconds / ms).
* **``SEXPIRETIME``/``SPEXPIRETIME``** — absolute expiry timestamp.
* **``SPERSIST``** — remove the member's TTL.

Every command takes a list of members and returns one result code per
member, in the order the members were given:

* ``-2`` — the member does not exist (or the key does not exist).
* ``0`` — an ``NX``/``XX``/``GT``/``LT`` condition was not met (expire
  commands only).
* ``1`` — the expiration was set / updated (or removed, for
  ``SPERSIST``).
* ``2`` — the member was **deleted** because the expiry is in the past
  (``SEXPIREAT``/``SPEXPIREAT`` only).
* ``-1`` — the member exists but has no TTL (read commands and
  ``SPERSIST`` only).

Example — expiring "session seats"::

    from aredis_om import SetMemberTTL

    ttl = SetMemberTTL(db)
    await db.sadd("seats:room:1", "alice", "bob", "carol")

    # Hold alice's seat for 5 minutes; NX only applies when there is
    # no TTL yet (a re-join within the window keeps the original
    # countdown).
    await ttl.expire("seats:room:1", 300, "alice", "bob", nx=True)
    # → [1, 1]

    remaining = await ttl.ttl("seats:room:1", "alice", "carol")
    # → [~300, -1]   (carol has no TTL)
"""

from typing import Any, List, Optional, Sequence, Union

# Result codes shared by the whole family.
RESULT_MEMBER_MISSING = -2
RESULT_NO_TTL = -1
RESULT_CONDITION_NOT_MET = 0
RESULT_SET = 1
RESULT_DELETED = 2

# Valid NX | XX | GT | LT condition tokens.
_CONDITIONS = ("NX", "XX", "GT", "LT")

# redis-py (8.1.0, and everything in this project's supported range) has
# no high-level bindings for the S* member-TTL commands, so every call
# goes through execute_command.


class SetMemberTTL:
    """Thin wrapper around the set-member TTL commands (Redis 8.12+).

    Each method issues one round trip and returns a list of per-member
    result codes, aligned with the order the members were passed. See
    the module docstring for the result-code legend.
    """

    def __init__(self, db: Any):
        self._db = db

    # ── write: relative TTL ─────────────────────────────────────────

    async def expire(
        self,
        key: str,
        seconds: int,
        *members: str,
        condition: Optional[str] = None,
    ) -> List[int]:
        """``SEXPIRE key seconds [NX|XX|GT|LT] MEMBERS n member ...``.

        Args:
            key: The set key.
            seconds: TTL in seconds.
            members: One or more member names.
            condition: Optional ``"NX"``, ``"XX"``, ``"GT"``, or ``"LT"``.
                ``NX`` only sets the TTL when the member has none yet;
                ``XX`` only when it already has one; ``GT``/``LT`` only
                when the new TTL is greater/less than the current one.

        Returns:
            Per-member: ``1`` set/updated, ``0`` condition not met,
            ``-2`` member (or key) missing.
        """
        args = _build_args("SEXPIRE", key, seconds, members, condition)
        return _parse_ints(await self._db.execute_command(*args))

    async def pexpire(
        self,
        key: str,
        milliseconds: int,
        *members: str,
        condition: Optional[str] = None,
    ) -> List[int]:
        """``SPEXPIRE key milliseconds [...] MEMBERS n member ...`` —
        millisecond variant of :meth:`expire`."""
        args = _build_args("SPEXPIRE", key, milliseconds, members, condition)
        return _parse_ints(await self._db.execute_command(*args))

    # ── write: absolute expiry ──────────────────────────────────────

    async def expireat(
        self,
        key: str,
        unix_time: int,
        *members: str,
        condition: Optional[str] = None,
    ) -> List[int]:
        """``SEXPIREAT key unix-time-seconds [...] MEMBERS n member ...``.

        Set member expiry to an absolute Unix timestamp (seconds). A
        timestamp in the past **deletes** the member (result ``2``).
        """
        args = _build_args("SEXPIREAT", key, unix_time, members, condition)
        return _parse_ints(await self._db.execute_command(*args))

    async def pexpireat(
        self,
        key: str,
        unix_time_ms: int,
        *members: str,
        condition: Optional[str] = None,
    ) -> List[int]:
        """``SPEXPIREAT key unix-time-ms [...] MEMBERS n member ...`` —
        millisecond variant of :meth:`expireat`."""
        args = _build_args("SPEXPIREAT", key, unix_time_ms, members, condition)
        return _parse_ints(await self._db.execute_command(*args))

    # ── read ────────────────────────────────────────────────────────

    async def ttl(self, key: str, *members: str) -> List[int]:
        """``STTL key MEMBERS n member ...`` — remaining TTL in seconds.

        Per-member: TTL seconds, ``-1`` no TTL, ``-2`` member missing.
        """
        args = _build_args("STTL", key, None, members, None)
        return _parse_ints(await self._db.execute_command(*args))

    async def pttl(self, key: str, *members: str) -> List[int]:
        """``SPTTL key MEMBERS n member ...`` — remaining TTL in ms."""
        args = _build_args("SPTTL", key, None, members, None)
        return _parse_ints(await self._db.execute_command(*args))

    async def expiretime(self, key: str, *members: str) -> List[int]:
        """``SEXPIRETIME key MEMBERS n member ...`` — absolute expiry as
        a Unix timestamp in seconds.

        Per-member: timestamp, ``-1`` no TTL, ``-2`` member missing.
        """
        args = _build_args("SEXPIRETIME", key, None, members, None)
        return _parse_ints(await self._db.execute_command(*args))

    async def pexpiretime(self, key: str, *members: str) -> List[int]:
        """``SPEXPIRETIME key MEMBERS n member ...`` — absolute expiry
        as a Unix timestamp in milliseconds."""
        args = _build_args("SPEXPIRETIME", key, None, members, None)
        return _parse_ints(await self._db.execute_command(*args))

    # ── write: remove expiry ────────────────────────────────────────

    async def persist(self, key: str, *members: str) -> List[int]:
        """``SPERSIST key MEMBERS n member ...`` — remove the TTL.

        Per-member: ``1`` removed, ``-1`` member had no TTL,
        ``-2`` member missing.
        """
        args = _build_args("SPERSIST", key, None, members, None)
        return _parse_ints(await self._db.execute_command(*args))


# ── helpers ──────────────────────────────────────────────────────────────


def _build_args(
    cmd: str,
    key: str,
    value: Optional[Union[int, float]],
    members: Sequence[str],
    condition: Optional[str],
) -> list:
    """Build the argument list for an S* member-TTL command.

    Layout (value omitted for the read commands)::

        CMD key value [COND] MEMBERS nummembers member ...
    """
    if not members:
        raise ValueError(f"{cmd} requires at least one member")
    if condition is not None:
        condition = str(condition).upper()
        if condition not in _CONDITIONS:
            raise ValueError(
                f"condition must be one of {_CONDITIONS}, got {condition!r}"
            )
    args: list = [cmd, key]
    if value is not None:
        args.append(int(value))
    if condition is not None:
        args.append(condition)
    args.extend(["MEMBERS", len(members), *members])
    return args


def _parse_ints(raw: Any) -> List[int]:
    """Normalise an array-of-integers reply across RESP2/RESP3 shapes."""
    if raw is None:
        return []
    if isinstance(raw, (bytes, bytearray, str)):
        # Unexpected scalar reply — treat as a single result.
        return [_to_int(raw)]
    return [_to_int(x) for x in raw]


def _to_int(x: Any) -> int:
    if isinstance(x, (bytes, bytearray)):
        return int(x.decode("utf-8"))
    return int(x)


# ── capability probe ─────────────────────────────────────────────────────


async def has_set_member_ttl(db: Any) -> bool:
    """Return ``True`` if the server supports set-member TTLs (8.12+).

    Uses ``COMMAND INFO sexpire``; replies for unknown commands surface
    as parser errors or nil entries, which are treated as "unsupported".
    """
    try:
        info = await db.execute_command("COMMAND", "INFO", "sexpire")
        return bool(info and all(info))
    except Exception:
        return False
