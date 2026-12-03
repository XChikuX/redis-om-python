# type: ignore
"""Integration tests for ListOps (LMOVEM/BLMOVEM — Redis 8.10+).

Skips gracefully on Redis < 8.10 (including Valkey, which lacks the
commands).
"""

import asyncio

import pytest

from aredis_om import get_redis_connection
from aredis_om.model.list_ops import ListOps, has_lmovem
from aredis_om.util import ASYNC_MODE

from .conftest import py_test_mark_asyncio


@pytest.fixture
def db():
    return get_redis_connection()


@pytest.fixture
def ops(db):
    return ListOps(db)


async def _require_lmovem(db):
    if not await has_lmovem(db):
        pytest.skip("LMOVEM requires Redis 8.10+")


class TestLmovem:
    @py_test_mark_asyncio
    async def test_move_all(self, ops, db, key_prefix):
        await _require_lmovem(db)
        src, dst = f"{key_prefix}:src", f"{key_prefix}:dst"
        await db.delete(src, dst)
        await db.rpush(src, "a", "b", "c")
        moved = await ops.lmovem(src, dst, "LEFT", "RIGHT", count=10, ordering="OBO")
        assert moved in (["a", "b", "c"], [b"a", b"b", b"c"])
        assert await db.llen(dst) == 3
        # Source deleted once empty.
        assert not await db.exists(src)

    @py_test_mark_asyncio
    async def test_move_up_to_count(self, ops, db, key_prefix):
        await _require_lmovem(db)
        src, dst = f"{key_prefix}:cnt_src", f"{key_prefix}:cnt_dst"
        await db.delete(src, dst)
        await db.rpush(src, "a", "b", "c")
        moved = await ops.lmovem(src, dst, "LEFT", "RIGHT", count=2, ordering="OBO")
        assert len(moved) == 2
        assert await db.llen(src) == 1

    @py_test_mark_asyncio
    async def test_bulk_ordering(self, ops, db, key_prefix):
        await _require_lmovem(db)
        src, dst = f"{key_prefix}:bulk_src", f"{key_prefix}:bulk_dst"
        await db.delete(src, dst)
        await db.rpush(src, "a", "b", "c")
        moved = await ops.lmovem(src, dst, "LEFT", "RIGHT", count=3, ordering="BULK")
        assert len(moved) == 3
        assert not await db.exists(src)

    @py_test_mark_asyncio
    async def test_default_moves_one(self, ops, db, key_prefix):
        await _require_lmovem(db)
        src, dst = f"{key_prefix}:one_src", f"{key_prefix}:one_dst"
        await db.delete(src, dst)
        await db.rpush(src, "a", "b", "c")
        moved = await ops.lmovem(src, dst, "LEFT", "RIGHT")
        assert moved in (["a"], [b"a"])
        assert await db.llen(src) == 2

    @py_test_mark_asyncio
    async def test_exactly_not_enough(self, ops, db, key_prefix):
        await _require_lmovem(db)
        src, dst = f"{key_prefix}:ex_src", f"{key_prefix}:ex_dst"
        await db.delete(src, dst)
        await db.rpush(src, "a", "b")
        # EXACTLY 5 with only 2 available → nil, nothing moved.
        assert (
            await ops.lmovem(src, dst, "LEFT", "RIGHT", exactly=5, ordering="OBO")
            is None
        )
        assert await db.llen(src) == 2

    @py_test_mark_asyncio
    async def test_exactly_satisfied(self, ops, db, key_prefix):
        await _require_lmovem(db)
        src, dst = f"{key_prefix}:ex2_src", f"{key_prefix}:ex2_dst"
        await db.delete(src, dst)
        await db.rpush(src, "a", "b", "c")
        moved = await ops.lmovem(src, dst, "LEFT", "RIGHT", exactly=2, ordering="OBO")
        assert len(moved) == 2
        assert await db.llen(src) == 1

    @py_test_mark_asyncio
    async def test_ordering_obo_matches_sequential_lmove(self, ops, db, key_prefix):
        await _require_lmovem(db)
        src, dst = f"{key_prefix}:obo_src", f"{key_prefix}:obo_dst"
        await db.delete(src, dst)
        await db.rpush(src, "a", "b", "c")
        moved = await ops.lmovem(src, dst, "LEFT", "RIGHT", count=3, ordering="OBO")
        # OBO pushes one-by-one → same order as sequential LMOVE calls.
        assert moved in (["a", "b", "c"], [b"a", b"b", b"c"])

    @py_test_mark_asyncio
    async def test_selector_requires_ordering(self, ops, db):
        # Client-side grammar enforcement.
        with pytest.raises(ValueError):
            await ops.lmovem("src", "dst", "LEFT", "RIGHT", count=2)
        with pytest.raises(ValueError):
            await ops.lmovem("src", "dst", "LEFT", "RIGHT", exactly=2)
        with pytest.raises(ValueError):
            await ops.lmovem(
                "src", "dst", "LEFT", "RIGHT", count=2, exactly=3, ordering="OBO"
            )

    @py_test_mark_asyncio
    async def test_right_left_directions(self, ops, db, key_prefix):
        await _require_lmovem(db)
        src, dst = f"{key_prefix}:rl_src", f"{key_prefix}:rl_dst"
        await db.delete(src, dst)
        await db.rpush(src, "a", "b", "c")
        moved = await ops.lmovem(src, dst, "RIGHT", "LEFT", count=1, ordering="OBO")
        assert len(moved) == 1
        assert await db.llen(src) == 2


class TestBlmovem:
    @py_test_mark_asyncio
    async def test_available_immediately(self, ops, db, key_prefix):
        await _require_lmovem(db)
        src, dst = f"{key_prefix}:bl_src", f"{key_prefix}:bl_dst"
        await db.delete(src, dst)
        await db.rpush(src, "x", "y")
        moved = await ops.blmovem(
            src, dst, "LEFT", "RIGHT", timeout=0.1, count=2, ordering="OBO"
        )
        assert len(moved) == 2

    @py_test_mark_asyncio
    async def test_timeout_on_empty(self, ops, db, key_prefix):
        await _require_lmovem(db)
        src, dst = f"{key_prefix}:blto_src", f"{key_prefix}:blto_dst"
        await db.delete(src, dst)
        assert await ops.blmovem(src, dst, "LEFT", "RIGHT", timeout=0.1) is None

    @py_test_mark_asyncio
    @pytest.mark.skipif(not ASYNC_MODE, reason="concurrent push is async-only")
    async def test_unblocks_when_pushed(self, ops, db, key_prefix):
        await _require_lmovem(db)
        src, dst = f"{key_prefix}:blp_src", f"{key_prefix}:blp_dst"
        await db.delete(src, dst)

        async def push_later():
            await asyncio.sleep(0.2)
            await db.rpush(src, "late")

        task = asyncio.ensure_future(push_later())
        moved = await ops.blmovem(src, dst, "LEFT", "RIGHT", timeout=2.0)
        await task
        assert moved in (["late"], [b"late"])

    @py_test_mark_asyncio
    @pytest.mark.skipif(not ASYNC_MODE, reason="concurrent push is async-only")
    async def test_exactly_unblocks_when_enough(self, ops, db, key_prefix):
        await _require_lmovem(db)
        src, dst = f"{key_prefix}:blex_src", f"{key_prefix}:blex_dst"
        await db.delete(src, dst)

        async def push_later():
            await asyncio.sleep(0.05)
            await db.rpush(src, "a")
            await asyncio.sleep(0.2)
            await db.rpush(src, "b")

        task = asyncio.ensure_future(push_later())
        moved = await ops.blmovem(
            src, dst, "LEFT", "RIGHT", timeout=5.0, exactly=2, ordering="OBO"
        )
        await task
        assert len(moved) == 2


class TestProbe:
    @py_test_mark_asyncio
    async def test_has_lmovem_matches_version(self, db):
        version = (await db.info("server"))["redis_version"]
        minor = int(version.split(".")[1])
        supported = await has_lmovem(db)
        if minor >= 10:
            assert supported is True
        if minor < 10:
            assert supported is False
