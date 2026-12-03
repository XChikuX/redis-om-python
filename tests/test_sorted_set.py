# type: ignore
"""Tests for SortedSetOps (AGGREGATE COUNT — Redis 8.8+).

Skips gracefully on Redis < 8.8.
"""

import pytest
import pytest_asyncio

from aredis_om import get_redis_connection
from aredis_om.model.sorted_set import (
    SortedSetOps,
    has_aggregate_count,
    has_zmove,
)

from .conftest import py_test_mark_asyncio


@pytest.fixture
def db():
    return get_redis_connection()


@pytest.fixture
def ops(db):
    return SortedSetOps(db)


@pytest_asyncio.fixture
async def sources(db, key_prefix):
    """Seed three sorted sets:
    z1 = {a:1, b:2, c:3, d:4}
    z2 = {b:2, c:3, e:5}
    z3 = {c:3, d:4, f:6}
    """
    z1, z2, z3 = f"{key_prefix}:z1", f"{key_prefix}:z2", f"{key_prefix}:z3"
    for key, members in [
        (z1, [("a", 1), ("b", 2), ("c", 3), ("d", 4)]),
        (z2, [("b", 2), ("c", 3), ("e", 5)]),
        (z3, [("c", 3), ("d", 4), ("f", 6)]),
    ]:
        await db.delete(key)
        if members:
            await db.zadd(key, dict(members))
    return z1, z2, z3


class TestCapability:
    @py_test_mark_asyncio
    async def test_has_aggregate_count(self, db):
        if not await has_aggregate_count(db):
            pytest.skip("AGGREGATE COUNT requires Redis 8.8+")
        assert await has_aggregate_count(db) is True


class TestZunionstoreCount:
    @py_test_mark_asyncio
    async def test_writes_counts(self, ops, db, sources, key_prefix):
        if not await has_aggregate_count(db):
            pytest.skip("AGGREGATE COUNT requires Redis 8.8+")
        z1, z2, z3 = sources
        dest = f"{key_prefix}:out"
        n = await ops.zunionstore_count(dest, z1, z2, z3)
        # Total distinct elements across all 3 sets: a,b,c,d,e,f = 6
        assert n == 6
        # a only in z1 → count 1
        assert await db.zscore(dest, "a") == 1
        # b in z1, z2 → count 2
        assert await db.zscore(dest, "b") == 2
        # c in z1, z2, z3 → count 3
        assert await db.zscore(dest, "c") == 3

    @py_test_mark_asyncio
    async def test_single_source(self, ops, db, sources, key_prefix):
        if not await has_aggregate_count(db):
            pytest.skip("AGGREGATE COUNT requires Redis 8.8+")
        z1 = sources[0]
        dest = f"{key_prefix}:out"
        n = await ops.zunionstore_count(dest, z1)
        assert n == 4
        # Every element in z1 should have score 1.
        for m in ("a", "b", "c", "d"):
            assert await db.zscore(dest, m) == 1


class TestZinterstoreCount:
    @py_test_mark_asyncio
    async def test_writes_counts(self, ops, db, sources, key_prefix):
        if not await has_aggregate_count(db):
            pytest.skip("AGGREGATE COUNT requires Redis 8.8+")
        z1, z2, z3 = sources
        dest = f"{key_prefix}:out"
        n = await ops.zinterstore_count(dest, z1, z2, z3)
        # Only c is in all 3 sets.
        assert n == 1
        assert await db.zscore(dest, "c") == 3

    @py_test_mark_asyncio
    async def test_two_set_intersection(self, ops, db, sources, key_prefix):
        if not await has_aggregate_count(db):
            pytest.skip("AGGREGATE COUNT requires Redis 8.8+")
        z1, z2 = sources[0], sources[1]
        dest = f"{key_prefix}:out"
        n = await ops.zinterstore_count(dest, z1, z2)
        # b and c are in both z1 and z2.
        assert n == 2
        assert await db.zscore(dest, "b") == 2
        assert await db.zscore(dest, "c") == 2


class TestZunionCountRead:
    @py_test_mark_asyncio
    async def test_returns_members(self, ops, db, sources):
        if not await has_aggregate_count(db):
            pytest.skip("AGGREGATE COUNT requires Redis 8.8+")
        z1, z2, z3 = sources
        members = await ops.zunion_count(z1, z2, z3)
        # All 6 distinct members in some order.
        assert sorted(members) == ["a", "b", "c", "d", "e", "f"]

    @py_test_mark_asyncio
    async def test_returns_members_with_scores(self, ops, db, sources):
        if not await has_aggregate_count(db):
            pytest.skip("AGGREGATE COUNT requires Redis 8.8+")
        z1, z2, z3 = sources
        out = await ops.zunion_count_with_scores(z1, z2, z3)
        # Convert to a dict for easy comparison.
        counts = {m: c for m, c in out}
        assert counts == {"a": 1, "b": 2, "c": 3, "d": 2, "e": 1, "f": 1}


class TestZinterCountRead:
    @py_test_mark_asyncio
    async def test_intersection(self, ops, db, sources):
        if not await has_aggregate_count(db):
            pytest.skip("AGGREGATE COUNT requires Redis 8.8+")
        z1, z2, z3 = sources
        members = await ops.zinter_count(z1, z2, z3)
        # Only c is in all three.
        assert members == ["c"]

    @py_test_mark_asyncio
    async def test_intersection_with_scores(self, ops, db, sources):
        if not await has_aggregate_count(db):
            pytest.skip("AGGREGATE COUNT requires Redis 8.8+")
        z1, z2, z3 = sources
        out = await ops.zinter_count_with_scores(z1, z2, z3)
        assert out == [("c", 3)]

    @py_test_mark_asyncio
    async def test_empty_intersection(self, ops, db, sources, key_prefix):
        if not await has_aggregate_count(db):
            pytest.skip("AGGREGATE COUNT requires Redis 8.8+")
        z1 = sources[0]
        empty = f"{key_prefix}:empty"
        await db.delete(empty)
        members = await ops.zinter_count(z1, empty)
        assert members == []


class TestEdgeCases:
    @py_test_mark_asyncio
    async def test_empty_sources_raises(self, ops, db):
        if not await has_aggregate_count(db):
            pytest.skip("AGGREGATE COUNT requires Redis 8.8+")
        with pytest.raises(ValueError, match="at least one"):
            await ops.zunion_count()


class TestEndToEnd:
    @py_test_mark_asyncio
    async def test_tag_co_occurrence(self, ops, db, key_prefix):
        """Realistic example: tag bitmaps as sorted sets, count overlaps.

        3 docs; 4 tags; each doc has a score = relevance (we use 1 here).
        z_redis has docs tagged 'redis': d1, d2.
        z_cache has docs tagged 'cache': d2, d3.
        z_perf has docs tagged 'perf': d1.
        """
        if not await has_aggregate_count(db):
            pytest.skip("AGGREGATE COUNT requires Redis 8.8+")
        z_redis = f"{key_prefix}:tag_redis"
        z_cache = f"{key_prefix}:tag_cache"
        z_perf = f"{key_prefix}:tag_perf"
        await db.delete(z_redis, z_cache, z_perf)
        await db.zadd(z_redis, {"d1": 1, "d2": 1})
        await db.zadd(z_cache, {"d2": 1, "d3": 1})
        await db.zadd(z_perf, {"d1": 1})
        # How many tags does each doc have?
        out = await ops.zunion_count_with_scores(z_redis, z_cache, z_perf)
        counts = {m: c for m, c in out}
        assert counts == {"d1": 2, "d2": 2, "d3": 1}


# ── ZMOVE family (Redis 8.12+) ─────────────────────────────────────────────


@pytest_asyncio.fixture
async def move_sources(db, key_prefix):
    """Seed a source sorted set: src = {a:1, b:2, c:3, d:4}."""
    src = f"{key_prefix}:mv_src"
    dst = f"{key_prefix}:mv_dst"
    await db.delete(src, dst)
    await db.zadd(src, {"a": 1, "b": 2, "c": 3, "d": 4})
    return src, dst


class TestZmoveCapability:
    @py_test_mark_asyncio
    async def test_has_zmove(self, db):
        if not await has_zmove(db):
            pytest.skip("ZMOVE requires Redis 8.12+")


class TestZmove:
    @py_test_mark_asyncio
    async def test_min_moves_one_by_default(self, ops, db, move_sources):
        if not await has_zmove(db):
            pytest.skip("ZMOVE requires Redis 8.12+")
        src, dst = move_sources
        moved = await ops.zmove(src, dst, "MIN")
        assert moved == [("a", 1.0)]
        assert await db.zrange(src, 0, -1) == ["b", "c", "d"]
        assert await db.zscore(dst, "a") == 1.0

    @py_test_mark_asyncio
    async def test_max_descending_order(self, ops, db, move_sources):
        if not await has_zmove(db):
            pytest.skip("ZMOVE requires Redis 8.12+")
        src, dst = move_sources
        moved = await ops.zmove(src, dst, "MAX", count=2)
        assert moved == [("d", 4.0), ("c", 3.0)]
        assert await db.zrange(src, 0, -1) == ["a", "b"]

    @py_test_mark_asyncio
    async def test_byscore_moves_all_matching(self, ops, db, move_sources):
        if not await has_zmove(db):
            pytest.skip("ZMOVE requires Redis 8.12+")
        src, dst = move_sources
        moved = await ops.zmove(src, dst, (2, 3))
        assert moved == [("b", 2.0), ("c", 3.0)]
        assert await db.zrange(src, 0, -1) == ["a", "d"]

    @py_test_mark_asyncio
    async def test_byscore_exclusive_bound(self, ops, db, move_sources):
        if not await has_zmove(db):
            pytest.skip("ZMOVE requires Redis 8.12+")
        src, dst = move_sources
        # (3 excludes the score-3 member itself.
        moved = await ops.zmove(src, dst, ("-inf", "(3"))
        assert moved == [("a", 1.0), ("b", 2.0)]

    @py_test_mark_asyncio
    async def test_byscore_with_count(self, ops, db, move_sources):
        if not await has_zmove(db):
            pytest.skip("ZMOVE requires Redis 8.12+")
        src, dst = move_sources
        moved = await ops.zmove(src, dst, (1, 4), count=2)
        assert moved == [("a", 1.0), ("b", 2.0)]

    @py_test_mark_asyncio
    async def test_same_key_is_noop(self, ops, db, move_sources):
        if not await has_zmove(db):
            pytest.skip("ZMOVE requires Redis 8.12+")
        src, dst = move_sources
        moved = await ops.zmove(src, src, "MIN", count=10)
        assert moved == []
        # Nothing was lost.
        assert await db.zcard(src) == 4

    @py_test_mark_asyncio
    async def test_missing_source(self, ops, db, key_prefix):
        if not await has_zmove(db):
            pytest.skip("ZMOVE requires Redis 8.12+")
        missing = f"{key_prefix}:mv_missing"
        dst = f"{key_prefix}:mv_dst2"
        await db.delete(missing, dst)
        assert await ops.zmove(missing, dst, "MIN") == []

    @py_test_mark_asyncio
    async def test_source_deleted_when_empty(self, ops, db, key_prefix):
        if not await has_zmove(db):
            pytest.skip("ZMOVE requires Redis 8.12+")
        src = f"{key_prefix}:mv_one"
        dst = f"{key_prefix}:mv_one_dst"
        await db.delete(src, dst)
        await db.zadd(src, {"only": 7})
        moved = await ops.zmove(src, dst, "MIN")
        assert moved == [("only", 7.0)]
        assert await db.exists(src) == 0
        assert await db.zscore(dst, "only") == 7.0

    @py_test_mark_asyncio
    async def test_existing_destination_member_score_replaced(
        self, ops, db, key_prefix
    ):
        if not await has_zmove(db):
            pytest.skip("ZMOVE requires Redis 8.12+")
        src = f"{key_prefix}:mv_over"
        dst = f"{key_prefix}:mv_over_dst"
        await db.delete(src, dst)
        await db.zadd(src, {"a": 1})
        await db.zadd(dst, {"a": 99, "kept": 100})
        moved = await ops.zmove(src, dst, "MIN")
        assert moved == [("a", 1.0)]
        # 'a' score replaced with the source score; 'kept' untouched.
        assert await db.zscore(dst, "a") == 1.0
        assert await db.zscore(dst, "kept") == 100.0

    @py_test_mark_asyncio
    async def test_count_zero_rejected_client_side(self, ops, db, move_sources):
        if not await has_zmove(db):
            pytest.skip("ZMOVE requires Redis 8.12+")
        src, dst = move_sources
        with pytest.raises(ValueError, match="positive"):
            await ops.zmove(src, dst, "MIN", count=0)


class TestBzmove:
    @py_test_mark_asyncio
    async def test_moves_lowest(self, ops, db, move_sources):
        if not await has_zmove(db):
            pytest.skip("BZMOVE requires Redis 8.12+")
        src, dst = move_sources
        moved = await ops.bzmove(src, dst, "MIN", 0.1)
        assert moved == [("a", 1.0)]
        assert await db.zscore(dst, "a") == 1.0

    @py_test_mark_asyncio
    async def test_times_out_on_empty_source(self, ops, db, key_prefix):
        if not await has_zmove(db):
            pytest.skip("BZMOVE requires Redis 8.12+")
        src = f"{key_prefix}:bz_empty"
        dst = f"{key_prefix}:bz_dst"
        await db.delete(src, dst)
        moved = await ops.bzmove(src, dst, "MIN", 0.05)
        assert moved == []

    @py_test_mark_asyncio
    async def test_score_range_rejected_client_side(self, ops, db, move_sources):
        if not await has_zmove(db):
            pytest.skip("BZMOVE requires Redis 8.12+")
        src, dst = move_sources
        with pytest.raises(ValueError, match="BZMOVE"):
            await ops.bzmove(src, dst, (1, 2), 1.0)


class TestZmovemember:
    @py_test_mark_asyncio
    async def test_moves_named_members_in_order(self, ops, db, move_sources):
        if not await has_zmove(db):
            pytest.skip("ZMOVEMEMBER requires Redis 8.12+")
        src, dst = move_sources
        moved = await ops.zmovemember(src, dst, "a", "d")
        assert moved == [("a", 1.0), ("d", 4.0)]
        assert await db.zrange(src, 0, -1) == ["b", "c"]

    @py_test_mark_asyncio
    async def test_missing_members_skipped(self, ops, db, move_sources):
        if not await has_zmove(db):
            pytest.skip("ZMOVEMEMBER requires Redis 8.12+")
        src, dst = move_sources
        moved = await ops.zmovemember(src, dst, "a", "ghost")
        assert moved == [("a", 1.0)]

    @py_test_mark_asyncio
    async def test_nx_condition(self, ops, db, key_prefix):
        if not await has_zmove(db):
            pytest.skip("ZMOVEMEMBER requires Redis 8.12+")
        src = f"{key_prefix}:mv_nx"
        dst = f"{key_prefix}:mv_nx_dst"
        await db.delete(src, dst)
        await db.zadd(src, {"a": 1, "b": 2})
        await db.zadd(dst, {"a": 50})  # 'a' already in destination.
        moved = await ops.zmovemember(src, dst, "a", "b", condition="NX")
        # NX skips members already present in the destination.
        assert moved == [("b", 2.0)]
        assert await db.zscore(src, "a") == 1.0

    @py_test_mark_asyncio
    async def test_xx_condition(self, ops, db, key_prefix):
        if not await has_zmove(db):
            pytest.skip("ZMOVEMEMBER requires Redis 8.12+")
        src = f"{key_prefix}:mv_xx"
        dst = f"{key_prefix}:mv_xx_dst"
        await db.delete(src, dst)
        await db.zadd(src, {"a": 1, "b": 2})
        await db.zadd(dst, {"a": 50})
        moved = await ops.zmovemember(src, dst, "a", "b", condition="XX")
        # XX moves only members already present in the destination.
        assert moved == [("a", 1.0)]
        assert await db.zscore(dst, "a") == 1.0
        assert await db.zscore(src, "b") == 2.0

    @py_test_mark_asyncio
    async def test_no_members_rejected_client_side(self, ops, db, move_sources):
        if not await has_zmove(db):
            pytest.skip("ZMOVEMEMBER requires Redis 8.12+")
        src, dst = move_sources
        with pytest.raises(ValueError, match="at least one member"):
            await ops.zmovemember(src, dst)
