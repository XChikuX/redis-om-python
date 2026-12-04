# type: ignore
"""Integration tests for SetOps (SUNIONCARD/SDIFFCARD — Redis 8.10+,
SADDEX — Redis 8.12+).

Skips gracefully on Redis < 8.10 / < 8.12.
"""

import time

import pytest

from aredis_om import get_redis_connection
from aredis_om.model.set_ops import SetOps, has_saddex
from aredis_om.model.set_ttl import SetMemberTTL

from .conftest import py_test_mark_asyncio, valkey_unsupported


@pytest.fixture
def db():
    return get_redis_connection()


@pytest.fixture
def ops(db):
    return SetOps(db)


class TestSunionCard:
    pytestmark = valkey_unsupported("SUNIONCARD")

    @py_test_mark_asyncio
    async def test_basic(self, ops, db, key_prefix):
        a, b = f"{key_prefix}:a", f"{key_prefix}:b"
        await db.delete(a, b)
        await db.sadd(a, "1", "2", "3")
        await db.sadd(b, "3", "4")
        assert await ops.sunion_card(a, b) == 4

    @py_test_mark_asyncio
    async def test_limit_stops_early(self, ops, db, key_prefix):
        a, b = f"{key_prefix}:la", f"{key_prefix}:lb"
        await db.delete(a, b)
        await db.sadd(a, "1", "2", "3")
        await db.sadd(b, "4", "5")
        assert await ops.sunion_card(a, b, limit=2) == 2

    @py_test_mark_asyncio
    async def test_approx_hint_accepted(self, ops, db, key_prefix):
        a, b = f"{key_prefix}:aa", f"{key_prefix}:ab"
        await db.delete(a, b)
        await db.sadd(a, "1")
        await db.sadd(b, "2")
        # Small sets: APPROX must still be exact.
        assert await ops.sunion_card(a, b, approx=True) == 2


class TestSdiffCard:
    pytestmark = valkey_unsupported("SDIFFCARD")

    @py_test_mark_asyncio
    async def test_basic(self, ops, db, key_prefix):
        a, b = f"{key_prefix}:da", f"{key_prefix}:db"
        await db.delete(a, b)
        await db.sadd(a, "1", "2", "3")
        await db.sadd(b, "3")
        assert await ops.sdiff_card(a, b) == 2

    @py_test_mark_asyncio
    async def test_multiple_subtrahends(self, ops, db, key_prefix):
        a, b, c = f"{key_prefix}:ma", f"{key_prefix}:mb", f"{key_prefix}:mc"
        await db.delete(a, b, c)
        await db.sadd(a, "1", "2", "3")
        await db.sadd(b, "2")
        await db.sadd(c, "3")
        assert await ops.sdiff_card(a, b, c) == 1

    @py_test_mark_asyncio
    async def test_limit(self, ops, db, key_prefix):
        a, b = f"{key_prefix}:mla", f"{key_prefix}:mlb"
        await db.delete(a, b)
        await db.sadd(a, "1", "2", "3")
        await db.sadd(b, "9")
        assert await ops.sdiff_card(a, b, limit=2) == 2

    @py_test_mark_asyncio
    async def test_no_temp_key_created(self, ops, db, key_prefix):
        """The point of the command: no result set is materialised."""
        a, b = f"{key_prefix}:nta", f"{key_prefix}:ntb"
        await db.delete(a, b)
        await db.sadd(a, "1", "2")
        await db.sadd(b, "2")
        await ops.sdiff_card(a, b)
        assert not await db.exists(f"{key_prefix}:nta_result")


class TestSaddex:
    @py_test_mark_asyncio
    async def test_add_with_expiry(self, ops, db, key_prefix):
        if not await has_saddex(db):
            pytest.skip("SADDEX requires Redis 8.12+")
        key = f"{key_prefix}:sx"
        await db.delete(key)
        assert await ops.saddex(key, "alice", "bob", ex=120) is True
        assert await db.scard(key) == 2
        assert await SetMemberTTL(db).ttl(key, "alice", "bob") == [120, 120]

    @py_test_mark_asyncio
    async def test_mnx_only_new_members(self, ops, db, key_prefix):
        if not await has_saddex(db):
            pytest.skip("SADDEX requires Redis 8.12+")
        key = f"{key_prefix}:mnx"
        await db.delete(key)
        await db.sadd(key, "existing")
        # MNX is a group condition: one existing member fails the whole add.
        assert await ops.saddex(key, "existing", "new", condition="MNX") is False
        assert await db.scard(key) == 1
        # Only new members → the condition holds.
        assert await ops.saddex(key, "new", condition="MNX") is True
        assert await db.scard(key) == 2

    @py_test_mark_asyncio
    async def test_mxx_readd_renews(self, ops, db, key_prefix):
        if not await has_saddex(db):
            pytest.skip("SADDEX requires Redis 8.12+")
        key = f"{key_prefix}:mxx"
        await db.delete(key)
        # MXX on a fresh key: nothing exists → 0.
        assert await ops.saddex(key, "a", condition="MXX", ex=60) is False
        await db.sadd(key, "a")
        assert await ops.saddex(key, "a", condition="MXX", ex=60) is True
        assert await SetMemberTTL(db).ttl(key, "a") == [60]

    @py_test_mark_asyncio
    async def test_keepttl(self, ops, db, key_prefix):
        if not await has_saddex(db):
            pytest.skip("SADDEX requires Redis 8.12+")
        key = f"{key_prefix}:kttl"
        await db.delete(key)
        assert await ops.saddex(key, "a", ex=120) is True
        # KEEPTTL on an unchanged member is a no-op (returns 0 in 8.12 final).
        assert await ops.saddex(key, "a", keepttl=True) is False
        assert await SetMemberTTL(db).ttl(key, "a") == [120]

    @py_test_mark_asyncio
    async def test_pxat_expiry_in_past_removes_member(self, ops, db, key_prefix):
        if not await has_saddex(db):
            pytest.skip("SADDEX requires Redis 8.12+")
        key = f"{key_prefix}:past"
        await db.delete(key)
        # An expiration in the past removes the member (per the docs:
        # "generates an srem event instead").
        result = await ops.saddex(key, "gone", pxat=int(time.time() * 1000) - 1000)
        assert result is False
        assert await db.scard(key) == 0


class TestProbe:
    @py_test_mark_asyncio
    async def test_has_saddex_matches_version(self, db):
        version = (await db.info("server"))["redis_version"]
        minor = int(version.split(".")[1])
        supported = await has_saddex(db)
        if minor >= 12:
            assert supported is True
        # Below 8.12 the probe must report unsupported.
        if minor < 12:
            assert supported is False
