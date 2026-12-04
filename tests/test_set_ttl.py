# type: ignore
"""Integration tests for SetMemberTTL (SEXPIRE family — Redis 8.12+).

Skips gracefully on Redis < 8.12 (including Valkey, which does not have
the S* member-TTL commands).
"""

import time

import pytest

from aredis_om import get_redis_connection
from aredis_om.model.set_ttl import SetMemberTTL, has_set_member_ttl

from .conftest import py_test_mark_asyncio


@pytest.fixture
def db():
    return get_redis_connection()


@pytest.fixture
def ttl(db):
    return SetMemberTTL(db)


class TestCapability:
    @py_test_mark_asyncio
    async def test_has_set_member_ttl(self, db):
        if not await has_set_member_ttl(db):
            pytest.skip("Set member TTL requires Redis 8.12+")


class TestExpire:
    @py_test_mark_asyncio
    async def test_expire_and_ttl(self, ttl, db, key_prefix):
        if not await has_set_member_ttl(db):
            pytest.skip("Set member TTL requires Redis 8.12+")
        key = f"{key_prefix}:seats"
        await db.delete(key)
        await db.sadd(key, "alice", "bob", "carol")
        results = await ttl.expire(key, 60, "alice", "bob", "ghost")
        assert results == [1, 1, -2]
        ttls = await ttl.ttl(key, "alice", "bob", "carol", "ghost")
        assert ttls[0] == 60
        assert ttls[1] == 60
        assert ttls[2] == -1
        assert ttls[3] == -2

    @py_test_mark_asyncio
    async def test_nx_condition(self, ttl, db, key_prefix):
        if not await has_set_member_ttl(db):
            pytest.skip("Set member TTL requires Redis 8.12+")
        key = f"{key_prefix}:nx"
        await db.delete(key)
        await db.sadd(key, "a", "b")
        # First NX sets it; a shorter follow-up NX is rejected.
        assert await ttl.expire(key, 60, "a", condition="NX") == [1]
        assert await ttl.expire(key, 10, "a", condition="NX") == [0]
        assert await ttl.ttl(key, "a") == [60]

    @py_test_mark_asyncio
    async def test_gt_lt_conditions(self, ttl, db, key_prefix):
        if not await has_set_member_ttl(db):
            pytest.skip("Set member TTL requires Redis 8.12+")
        key = f"{key_prefix}:gtlt"
        await db.delete(key)
        await db.sadd(key, "a")
        assert await ttl.expire(key, 60, "a") == [1]
        # 30 < 60: GT rejects.
        assert await ttl.expire(key, 30, "a", condition="GT") == [0]
        # 120 > 60: GT accepts.
        assert await ttl.expire(key, 120, "a", condition="GT") == [1]
        # 60 < 120: LT accepts.
        assert await ttl.expire(key, 60, "a", condition="LT") == [1]
        # 120 >= 60: LT rejects now.
        assert await ttl.expire(key, 120, "a", condition="LT") == [0]

    @py_test_mark_asyncio
    async def test_missing_key_reports_member_missing(self, ttl, db, key_prefix):
        if not await has_set_member_ttl(db):
            pytest.skip("Set member TTL requires Redis 8.12+")
        key = f"{key_prefix}:nothere"
        await db.delete(key)
        assert await ttl.expire(key, 60, "a") == [-2]
        assert await ttl.ttl(key, "a") == [-2]


class TestPexpire:
    @py_test_mark_asyncio
    async def test_pexpire_and_pttl(self, ttl, db, key_prefix):
        if not await has_set_member_ttl(db):
            pytest.skip("Set member TTL requires Redis 8.12+")
        key = f"{key_prefix}:pexp"
        await db.delete(key)
        await db.sadd(key, "a", "b")
        assert await ttl.pexpire(key, 1500, "a", "b") == [1, 1]
        pttls = await ttl.pttl(key, "a", "b")
        assert 1400 <= pttls[0] <= 1500
        assert 1400 <= pttls[1] <= 1500
        # STTL reports the rounded-up seconds value.
        assert await ttl.ttl(key, "a") == [2]


class TestExpireat:
    @py_test_mark_asyncio
    async def test_future_expireat_and_expiretime(self, ttl, db, key_prefix):
        if not await has_set_member_ttl(db):
            pytest.skip("Set member TTL requires Redis 8.12+")
        key = f"{key_prefix}:at"
        await db.delete(key)
        await db.sadd(key, "a", "b")
        now = int(time.time())
        assert await ttl.expireat(key, now + 60, "a", "b") == [1, 1]
        assert await ttl.ttl(key, "a") == [60]
        # Absolute expiry timestamp echoes what we set.
        expires = await ttl.expiretime(key, "a", "b")
        assert expires[0] == now + 60
        assert expires[1] == now + 60
        # b has an expiry; pexpiretime returns it in ms.
        pexpires = await ttl.pexpiretime(key, "a")
        assert pexpires[0] == (now + 60) * 1000

    @py_test_mark_asyncio
    async def test_past_expireat_deletes_member(self, ttl, db, key_prefix):
        if not await has_set_member_ttl(db):
            pytest.skip("Set member TTL requires Redis 8.12+")
        key = f"{key_prefix}:past"
        await db.delete(key)
        await db.sadd(key, "a", "b")
        now = int(time.time())
        results = await ttl.expireat(key, now - 10, "a", "b")
        assert results == [2, 2]
        # Both members were removed by the past expiry.
        assert await db.smembers(key) == set()
        assert await ttl.ttl(key, "a") == [-2]

    @py_test_mark_asyncio
    async def test_expiretime_no_ttl(self, ttl, db, key_prefix):
        if not await has_set_member_ttl(db):
            pytest.skip("Set member TTL requires Redis 8.12+")
        key = f"{key_prefix}:nottl"
        await db.delete(key)
        await db.sadd(key, "a")
        assert await ttl.expiretime(key, "a") == [-1]


class TestPersist:
    @py_test_mark_asyncio
    async def test_persist_removes_ttl(self, ttl, db, key_prefix):
        if not await has_set_member_ttl(db):
            pytest.skip("Set member TTL requires Redis 8.12+")
        key = f"{key_prefix}:persist"
        await db.delete(key)
        await db.sadd(key, "a", "b")
        await ttl.expire(key, 60, "a")
        assert await ttl.persist(key, "a", "b") == [1, -1]
        assert await ttl.ttl(key, "a", "b") == [-1, -1]
        # Persisting again: member exists but has no TTL.
        assert await ttl.persist(key, "a") == [-1]
        # The member itself is still in the set.
        assert await db.sismember(key, "a")


class TestEndToEnd:
    @py_test_mark_asyncio
    async def test_seat_hold_workflow(self, ttl, db, key_prefix):
        """Realistic flow: hold seats for 5 minutes, release one early.

        A set holds free seats per room; each held seat gets a TTL so
        unclaimed holds expire automatically, while free seats stay.
        """
        if not await has_set_member_ttl(db):
            pytest.skip("Set member TTL requires Redis 8.12+")
        key = f"{key_prefix}:room1"
        await db.delete(key)
        await db.sadd(key, "seat1", "seat2", "seat3")
        await ttl.expire(key, 300, "seat1", "seat2", condition="NX")
        # Customer releases seat2 explicitly.
        await ttl.persist(key, "seat2")
        ttls = await ttl.ttl(key, "seat1", "seat2", "seat3")
        assert 295 <= ttls[0] <= 300
        assert ttls[1] == -1
        assert ttls[2] == -1
