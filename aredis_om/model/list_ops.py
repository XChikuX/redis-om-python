"""Multi-element list moves (Redis 8.10+).

``LMOVEM`` atomically moves up to — or exactly — a number of elements
from one list to another and returns them, in destination order. It is
the batch analogue of ``LMOVE``: one round trip instead of N, with the
whole transfer applied atomically. The source key is deleted when its
last element is moved.

``BLMOVEM`` is the blocking variant: it waits up to *timeout* seconds
for enough elements to become available (like ``BLPOP`` vs ``LPUSH``).

Both commands accept a count selector and an ordering hint:

* ``COUNT n`` — move up to *n* elements (fewer is fine when the source
  runs out).
* ``EXACTLY n`` — move exactly *n* elements; when the source has fewer,
  nothing is moved and the reply is ``nil`` (``BLMOVEM`` keeps waiting).
* ``OBO`` — one-by-one push/pop semantics (elements arrive in source
  order when pushing LEFT/LEFT, matching N sequential ``LMOVE`` calls).
* ``BULK`` — the whole batch is pushed as one block (cheaper; the
  elements end up reversed relative to ``OBO`` for LEFT/LEFT pushes).

Per the command grammar, a ``COUNT``/``EXACTLY`` selector **must** be
accompanied by an ``OBO``/``BULK`` ordering; the wrapper enforces this
client-side.

Example — batch queue hand-off::

    from aredis_om import ListOps

    ops = ListOps(db)
    while True:
        batch = await ops.lmovem("jobs:pending", "jobs:working",
                                 "LEFT", "RIGHT", count=100)
        if not batch:
            break
        process(batch)

Example — blocking worker (async)::

    batch = await ops.blmovem("jobs:pending", "jobs:working",
                              "LEFT", "RIGHT", timeout=5.0, exactly=10)
    # → None on timeout, else exactly 10 elements
"""

from typing import Any, List, Optional

# redis-py (8.1.0, and everything in this project's supported range) has
# no high-level bindings for LMOVEM / BLMOVEM, so every call goes
# through execute_command.

_SIDES = ("LEFT", "RIGHT")
_ORDERINGS = ("OBO", "BULK")


class ListOps:
    """Wrapper around ``LMOVEM``/``BLMOVEM`` (Redis 8.10+).

    Each method issues one round trip and returns the moved elements in
    destination order, or ``None`` when nothing was moved (``EXACTLY``
    could not be satisfied / ``BLMOVEM`` timed out).
    """

    def __init__(self, db: Any):
        self._db = db

    async def lmovem(
        self,
        source: str,
        destination: str,
        wherefrom: str = "LEFT",
        whereto: str = "RIGHT",
        *,
        count: Optional[int] = None,
        exactly: Optional[int] = None,
        ordering: Optional[str] = None,
    ) -> Optional[List[Any]]:
        """``LMOVEM src dst <LEFT|RIGHT> <LEFT|RIGHT>
        [COUNT n | EXACTLY n] [OBO | BULK]``.

        Args:
            source: List to pop from.
            destination: List to push to.
            wherefrom: ``"LEFT"`` or ``"RIGHT"`` — the pop side.
            whereto: ``"LEFT"`` or ``"RIGHT"`` — the push side.
            count: Move up to this many elements. Mutually exclusive
                with *exactly*.
            exactly: Move exactly this many elements or nothing at all
                (reply ``None``). Mutually exclusive with *count*.
            ordering: ``"OBO"`` (one-by-one, sequential-``LMOVE``
                semantics) or ``"BULK"`` (single block push).

        Returns:
            The moved elements in destination order, or ``None`` when an
            ``EXACTLY`` request could not be satisfied.
        """
        args = _build_lmovem_args(
            "LMOVEM",
            source,
            destination,
            wherefrom,
            whereto,
            count,
            exactly,
            ordering,
        )
        return _parse_elements(await self._db.execute_command(*args))

    async def blmovem(
        self,
        source: str,
        destination: str,
        wherefrom: str = "LEFT",
        whereto: str = "RIGHT",
        *,
        timeout: float = 0.0,
        count: Optional[int] = None,
        exactly: Optional[int] = None,
        ordering: Optional[str] = None,
    ) -> Optional[List[Any]]:
        """``BLMOVEM src dst <LEFT|RIGHT> <LEFT|RIGHT> timeout
        [COUNT n | EXACTLY n] [OBO | BULK]`` — blocking variant of
        :meth:`lmovem`.

        Args:
            timeout: Seconds to wait for elements (``0`` waits
                indefinitely — use with care in async code).

        Returns:
            The moved elements in destination order, or ``None`` when
            the timeout expired (or an ``EXACTLY`` batch was still not
            available).

        See :meth:`lmovem` for the remaining arguments.
        """
        args = _build_lmovem_args(
            "BLMOVEM",
            source,
            destination,
            wherefrom,
            whereto,
            count,
            exactly,
            ordering,
            timeout=timeout,
        )
        return _parse_elements(await self._db.execute_command(*args))


# ── helpers ──────────────────────────────────────────────────────────────


def _build_lmovem_args(
    cmd: str,
    source: str,
    destination: str,
    wherefrom: str,
    whereto: str,
    count: Optional[int],
    exactly: Optional[int],
    ordering: Optional[str],
    timeout: Optional[float] = None,
) -> list:
    if count is not None and exactly is not None:
        raise ValueError("use either count or exactly, not both")
    if (count is not None or exactly is not None) and ordering is None:
        raise ValueError(
            "a COUNT/EXACTLY selector requires an ordering "
            '("OBO" or "BULK") per the LMOVEM grammar'
        )
    wherefrom = str(wherefrom).upper()
    whereto = str(whereto).upper()
    if wherefrom not in _SIDES:
        raise ValueError(f"wherefrom must be one of {_SIDES}, got {wherefrom!r}")
    if whereto not in _SIDES:
        raise ValueError(f"whereto must be one of {_SIDES}, got {whereto!r}")
    args: list = [cmd, source, destination, wherefrom, whereto]
    if timeout is not None:
        args.append(float(timeout))
    if count is not None:
        args += ["COUNT", int(count)]
    elif exactly is not None:
        args += ["EXACTLY", int(exactly)]
    if ordering is not None:
        ordering = str(ordering).upper()
        if ordering not in _ORDERINGS:
            raise ValueError(f"ordering must be one of {_ORDERINGS}, got {ordering!r}")
        args.append(ordering)
    return args


def _parse_elements(raw: Any) -> Optional[List[Any]]:
    """Normalise the element-array reply across RESP2/RESP3 and nil."""
    if raw is None:
        return None
    if isinstance(raw, (bytes, bytearray, str)):
        # Unexpected scalar reply — treat as a single element.
        return [raw]
    return list(raw)


# ── capability probe ─────────────────────────────────────────────────────


async def has_lmovem(db: Any) -> bool:
    """Return ``True`` if the server supports ``LMOVEM`` (8.10+).

    Uses ``COMMAND INFO lmovem``; replies for unknown commands surface
    as parser errors or nil entries, which are treated as "unsupported".
    """
    try:
        info = await db.execute_command("COMMAND", "INFO", "lmovem")
        return bool(info and all(info))
    except Exception:
        return False
