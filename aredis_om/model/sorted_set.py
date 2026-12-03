"""Sorted set ``AGGREGATE COUNT`` operator (Redis 8.8+).

Redis 8.8 added ``COUNT`` as a new value for the ``AGGREGATE`` argument
on sorted-set union / intersection commands. Previously ``AGGREGATE``
only accepted ``SUM``, ``MIN``, or ``MAX`` — ``COUNT`` now lets you count
how many of the input sorted sets contain each element without
summing scores.

Commands updated:

* ``ZUNION`` / ``ZUNIONSTORE``
* ``ZINTER`` / ``ZINTERSTORE``

``ZDIFF`` / ``ZDIFFSTORE`` are unchanged: by definition, every output
element appears in exactly one source set, so the count is always 1.

Redis 8.12 added the atomic **move** family — ``ZMOVE``, ``BZMOVE`` and
``ZMOVEMEMBER`` — which is also wrapped by this module (see
:meth:`SortedSetOps.zmove`). Moves transfer members between sorted sets
in a single round trip, preserving scores; the source key is deleted
when its last member is moved.

Example — count tag co-occurrences::

    import asyncio
    from aredis_om.model.sorted_set import SortedSetOps

    async def main():
        ops = SortedSetOps(db)
        # 3 sorted sets: docs tagged "redis", "cache", "performance".
        # Each doc's score is its popularity.
        ...
        await ops.zunion_count(
            "co_occurrence",
            "redis", "cache", "performance",
        )
        # → result: { doc_id : count_of_3_tags_the_doc_has }
"""

from __future__ import annotations

from typing import Any, Iterable, List, Optional, Sequence, Tuple, Union


class SortedSetOps:
    """Wrapper around ``AGGREGATE COUNT`` (Redis 8.8+) and the atomic
    move family ``ZMOVE``/``BZMOVE``/``ZMOVEMEMBER`` (Redis 8.12+).

    Each method issues one round trip and returns the parsed result.
    For the read variants (``zunion_count`` / ``zinter_count``) the
    caller may request ``with_scores=True`` to receive ``(member, count)``
    tuples. The move methods return ``(member, score)`` tuples and an
    empty list when nothing was moved.
    """

    def __init__(self, db: Any):
        self._db = db

    # ── ZUNIONSTORE destination key [key ...] AGGREGATE COUNT ───────────

    async def zunionstore_count(self, dest: str, *sources: str) -> int:
        """``ZUNIONSTORE dest numkeys key... AGGREGATE COUNT`` — write.

        Stores the per-element **count** of input sets that contain each
        member as the score. Returns the number of elements written.
        """
        return int(
            await self._db.execute_command(
                "ZUNIONSTORE",
                dest,
                len(sources),
                *sources,
                "AGGREGATE",
                "COUNT",
            )
        )

    # ── ZINTERSTORE destination key [key ...] AGGREGATE COUNT ───────────

    async def zinterstore_count(self, dest: str, *sources: str) -> int:
        """``ZINTERSTORE dest numkeys key... AGGREGATE COUNT`` — write.

        Stores the per-element count of input sets containing each
        member (equivalent to the intersection size, always a positive
        integer for members present in all source sets). Returns the
        number of elements written.
        """
        return int(
            await self._db.execute_command(
                "ZINTERSTORE",
                dest,
                len(sources),
                *sources,
                "AGGREGATE",
                "COUNT",
            )
        )

    # ── ZUNION numkeys key [key ...] AGGREGATE COUNT ────────────────────

    async def zunion_count(
        self, *sources: str
    ) -> Union[list[str], list[Tuple[str, int]]]:
        """``ZUNION numkeys key... AGGREGATE COUNT`` — read.

        Returns:

        * ``list[str]`` when called with ``with_scores=False`` (default).
        * ``list[tuple[str, int]]`` when called with
          ``with_scores=True``: each tuple is ``(member, count)``.

        Use the ``with_scores`` keyword argument to switch.
        """
        return await self._aggregate_count(
            "ZUNION",
            sources,
            with_scores=False,
        )

    async def zunion_count_with_scores(
        self, *sources: str
    ) -> Union[list[str], list[Tuple[str, int]]]:
        """``ZUNION ... AGGREGATE COUNT WITHSCORES`` — convenience for
        tuple-form results.

        Returns ``list[tuple[str, int]]`` when scores are present; the
        declared ``Union`` widens the type to satisfy mypy because the
        underlying parser may return bare members if the server replies
        without WITHSCORES (it shouldn't, but the union documents that
        ``_aggregate_count`` is the source of truth).
        """
        return await self._aggregate_count(
            "ZUNION",
            sources,
            with_scores=True,
        )

    # ── ZINTER numkeys key [key ...] AGGREGATE COUNT ────────────────────

    async def zinter_count(
        self, *sources: str
    ) -> Union[list[str], list[Tuple[str, int]]]:
        """``ZINTER numkeys key... AGGREGATE COUNT`` — read.

        Members returned are those present in every source set. Scores
        are the count of source sets containing each member — always
        equal to ``len(sources)`` for this command.
        """
        return await self._aggregate_count(
            "ZINTER",
            sources,
            with_scores=False,
        )

    async def zinter_count_with_scores(
        self, *sources: str
    ) -> Union[list[str], list[Tuple[str, int]]]:
        """``ZINTER ... AGGREGATE COUNT WITHSCORES``."""
        return await self._aggregate_count(
            "ZINTER",
            sources,
            with_scores=True,
        )

    # ── atomic moves (Redis 8.12+) ──────────────────────────────────────

    async def zmove(
        self,
        source: str,
        destination: str,
        selection: Union[str, Tuple[Union[str, float], Union[str, float]]],
        *,
        count: Optional[int] = None,
    ) -> List[Tuple[str, float]]:
        """``ZMOVE source destination <MIN | MAX | BYSCORE lo hi> [COUNT n]``.

        Atomically move members from ``source`` to ``destination``,
        preserving their scores. The source key is deleted when its
        last member moves. If a moved member already exists in the
        destination, its score is replaced; other destination members
        are retained.

        Args:
            source: Source sorted-set key.
            destination: Destination sorted-set key (created if needed).
            selection: ``"MIN"`` (lowest-scoring members, ascending) or
                ``"MAX"`` (highest-scoring, descending), or a
                ``(min_score, max_score)`` tuple for ``BYSCORE``. Score
                bounds are inclusive; prefix a bound with ``(`` to make
                it exclusive and use ``"-inf"``/``"+inf"`` for unbounded
                ends. Without ``COUNT``, ``MIN``/``MAX`` move **one**
                member and ``BYSCORE`` moves **all** matching members.
            count: Move at most this many members (positive integer).

        Returns:
            ``[(member, score), ...]`` in the order moved — or an
            empty list when nothing was moved (source missing, no
            scores matched, or source and destination are the same
            key).

        Note:
            On Redis Cluster both keys must hash to the same slot —
            use a shared hash tag, e.g. ``queue:{u1}`` /
            ``batch:{u1}:next``.
        """
        args: list = ["ZMOVE", source, destination]
        args.extend(_selection_args("ZMOVE", selection))
        args.extend(_count_args("ZMOVE", count))
        return _parse_move_result(await self._db.execute_command(*args))

    async def bzmove(
        self,
        source: str,
        destination: str,
        selection: str,
        timeout: float,
        *,
        count: Optional[int] = None,
    ) -> List[Tuple[str, float]]:
        """``BZMOVE source destination <MIN | MAX> timeout [COUNT n]`` —
        blocking :meth:`zmove`.

        Blocks up to ``timeout`` seconds when the source is empty,
        then returns an empty list. ``timeout=0`` blocks forever.
        ``BYSCORE`` selection is **not** supported by the server here —
        only ``"MIN"``/``"MAX"``.

        Returns:
            ``[(member, score), ...]``, or an empty list when nothing
            was moved before the timeout (or the source and destination
            are the same key).
        """
        args: list = ["BZMOVE", source, destination]
        args.extend(_selection_args("BZMOVE", selection))
        if timeout < 0:
            raise ValueError("timeout must be >= 0")
        args.append(float(timeout))
        args.extend(_count_args("BZMOVE", count))
        return _parse_move_result(await self._db.execute_command(*args))

    async def zmovemember(
        self,
        source: str,
        destination: str,
        *members: str,
        condition: Optional[str] = None,
    ) -> List[Tuple[str, float]]:
        """``ZMOVEMEMBER source destination [NX|XX] MEMBERS n member ...``.

        Move named members between sorted sets, preserving scores, in
        the order they were given. Missing members are skipped,
        duplicates are moved once.

        Args:
            source: Source sorted-set key.
            destination: Destination sorted-set key.
            members: Member names to move. At least one is required.
            condition: ``"NX"`` — only move members **absent** from the
                destination; ``"XX"`` — only move members already
                present there.

        Returns:
            ``[(member, score), ...]`` for the members actually moved,
            or an empty list when nothing qualified (source missing,
            no member matched, or source and destination are the same
            key).
        """
        if not members:
            raise ValueError("zmovemember() requires at least one member")
        if condition is not None:
            condition = str(condition).upper()
            if condition not in ("NX", "XX"):
                raise ValueError("condition must be 'NX' or 'XX', got %r" % condition)
        args: list = ["ZMOVEMEMBER", source, destination]
        if condition is not None:
            args.append(condition)
        args.extend(["MEMBERS", len(members), *members])
        return _parse_move_result(await self._db.execute_command(*args))

    # ── internal ────────────────────────────────────────────────────────

    async def _aggregate_count(
        self,
        cmd: str,
        sources: Sequence[str],
        *,
        with_scores: bool,
    ) -> Union[list[str], list[Tuple[str, int]]]:
        if len(sources) < 1:
            raise ValueError(f"{cmd} requires at least one source key")
        args: list = [cmd, len(sources), *sources, "AGGREGATE", "COUNT"]
        if with_scores:
            args.append("WITHSCORES")
        raw = await self._db.execute_command(*args)
        return _parse_zresult(raw, with_scores)


# ── helpers ─────────────────────────────────────────────────────────────


def _parse_zresult(
    raw: Any, with_scores: bool
) -> Union[list[str], list[Tuple[str, int]]]:
    """Normalise a ZUNION/ZINTER reply.

    Handles three shapes:

    * RESP3 / redis-py 8: ``[[member, score], [member, score], ...]``
    * RESP3 dict: ``{member: score}``
    * RESP2 flat: ``[member, score, member, score, ...]``
    """
    if raw is None:
        return []
    if isinstance(raw, dict):
        if not with_scores:
            return [str(k) for k in raw.keys()]
        return [(_str(k), int(_num(v))) for k, v in raw.items()]
    items = list(raw)
    if not items:
        return []

    # RESP3 with WITHSCORES returns a list of [member, score] pairs.
    if isinstance(items[0], (list, tuple)):
        if not with_scores:
            return [_str(pair[0]) for pair in items]
        return [(_str(pair[0]), int(_num(pair[1]))) for pair in items]

    # RESP2 flat list.
    if not with_scores:
        return [_str(x) for x in items]
    out: list[Tuple[str, int]] = []
    for i in range(0, len(items) - 1, 2):
        out.append((_str(items[i]), int(_num(items[i + 1]))))
    return out


def _parse_move_result(raw: Any) -> List[Tuple[str, float]]:
    """Normalise a ``ZMOVE``/``BZMOVE``/``ZMOVEMEMBER`` reply.

    The server replies with nil when nothing was moved, otherwise a
    nested array of ``[member, score]`` pairs (RESP2 sends scores as
    bulk strings, RESP3 as doubles). Both are folded into
    ``(str, float)`` tuples; nil becomes ``[]``.
    """
    if raw is None:
        return []
    items = list(raw)
    out: List[Tuple[str, float]] = []
    for pair in items:
        member, score = pair[0], pair[1]
        out.append((_str(member), float(score)))
    return out


def _selection_args(
    cmd: str,
    selection: Union[str, Tuple[Union[str, float], Union[str, float]]],
) -> list:
    """Validate and render the ``MIN | MAX | BYSCORE lo hi`` block."""
    if isinstance(selection, str):
        token = selection.upper()
        if token not in ("MIN", "MAX"):
            raise ValueError(
                f"{cmd} selection must be 'MIN', 'MAX', or a "
                f"(min_score, max_score) tuple, got {selection!r}"
            )
        return [token]
    if cmd == "BZMOVE":
        # The server rejects BYSCORE here with a syntax error; fail fast
        # with a clear message instead.
        raise ValueError(
            "BZMOVE only supports 'MIN' or 'MAX' selection, got a score "
            "range; use non-blocking zmove() for BYSCORE"
        )
    try:
        lo, hi = selection
    except (TypeError, ValueError):
        raise ValueError(
            f"{cmd} selection must be 'MIN', 'MAX', or a "
            f"(min_score, max_score) tuple, got {selection!r}"
        ) from None
    return ["BYSCORE", lo, hi]


def _count_args(cmd: str, count: Optional[int]) -> list:
    """Validate and render the optional ``COUNT n`` block."""
    if count is None:
        return []
    if int(count) <= 0:
        raise ValueError(f"{cmd} count must be a positive integer, got {count!r}")
    return ["COUNT", int(count)]


def _str(x: Any) -> str:
    if isinstance(x, (bytes, bytearray)):
        return x.decode("utf-8")
    return str(x)


def _num(x: Any) -> int:
    if isinstance(x, (bytes, bytearray)):
        return int(x.decode("utf-8"))
    return int(x)


# ── capability probe ────────────────────────────────────────────────────


async def has_aggregate_count(db: Any) -> bool:
    """Return ``True`` if ``ZUNION ... AGGREGATE COUNT`` is supported (8.8+)."""
    try:
        # Use a temporary key; if COUNT is unknown, server returns
        # ``ERR syntax error`` rather than crashing the client.
        await db.execute_command(
            "ZUNION", 1, "__agg_count_probe__", "AGGREGATE", "COUNT"
        )
        await db.delete("__agg_count_probe__")
        return True
    except Exception:
        return False


async def has_zmove(db: Any) -> bool:
    """Return ``True`` if the ``ZMOVE`` family is supported (Redis 8.12+).

    Probes ``COMMAND INFO zmove``; unknown commands surface as parser
    errors or nil entries, which are treated as "unsupported".
    """
    try:
        info = await db.execute_command("COMMAND", "INFO", "zmove")
        return bool(info and all(info))
    except Exception:
        return False
