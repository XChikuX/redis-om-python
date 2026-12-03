# type: ignore
"""Integration tests for BlessOps (BLESS — Redis 8.12+).

Skips gracefully on Redis < 8.12 (including Valkey, which does not have
the BLESS command).
"""

import pytest

from aredis_om import ResponseError, get_redis_connection
from aredis_om.model.bless import BlessOps, has_bless

from .conftest import py_test_mark_asyncio


@pytest.fixture
def db():
    return get_redis_connection()


@pytest.fixture
def bless(db):
    return BlessOps(db)


class TestCapability:
    @py_test_mark_asyncio
    async def test_has_bless(self, db):
        if not await has_bless(db):
            pytest.skip("BLESS requires Redis 8.12+")


class TestSet:
    @py_test_mark_asyncio
    async def test_set_idempotent(self, bless, db, key_prefix):
        if not await has_bless(db):
            pytest.skip("BLESS requires Redis 8.12+")
        key = f"{key_prefix}:config"
        await db.delete(key)
        await db.set(key, "primary")
        assert await bless.set(key) is True
        # Second call: already blessed → False.
        assert await bless.set(key) is False

    @py_test_mark_asyncio
    async def test_set_missing_key_raises(self, bless, db, key_prefix):
        if not await has_bless(db):
            pytest.skip("BLESS requires Redis 8.12+")
        key = f"{key_prefix}:missing"
        await db.delete(key)
        with pytest.raises(ResponseError):
            await bless.set(key)


class TestGet:
    @py_test_mark_asyncio
    async def test_get_after_set_and_clear(self, bless, db, key_prefix):
        if not await has_bless(db):
            pytest.skip("BLESS requires Redis 8.12+")
        key = f"{key_prefix}:flags"
        await db.delete(key)
        await db.set(key, "v")
        assert await bless.get(key) == []
        await bless.set(key)
        assert await bless.get(key) == ["NO-EVICT"]
        await bless.clear(key)
        assert await bless.get(key) == []


class TestClear:
    @py_test_mark_asyncio
    async def test_clear_idempotent(self, bless, db, key_prefix):
        if not await has_bless(db):
            pytest.skip("BLESS requires Redis 8.12+")
        key = f"{key_prefix}:clearme"
        await db.delete(key)
        await db.set(key, "v")
        await bless.set(key)
        assert await bless.clear(key) is True
        # Clearing again: no flags left → False.
        assert await bless.clear(key) is False


class TestScan:
    @py_test_mark_asyncio
    async def test_scan_finds_blessed_keys(self, bless, db, key_prefix):
        if not await has_bless(db):
            pytest.skip("BLESS requires Redis 8.12+")
        k1 = f"{key_prefix}:scan1"
        k2 = f"{key_prefix}:scan2"
        await db.delete(k1, k2)
        await db.set(k1, "v1")
        await db.set(k2, "v2")
        await bless.set(k1)
        await bless.set(k2)
        try:
            found = []
            cursor = 0
            for _ in range(100):  # hard bound, like SCAN
                cursor, keys = await bless.scan(cursor, count=100)
                found.extend(keys)
                if cursor == 0:
                    break
            assert k1 in found
            assert k2 in found
        finally:
            await bless.clear(k1)
            await bless.clear(k2)


class TestEndToEnd:
    @py_test_mark_asyncio
    async def test_protect_configuration_keys(self, bless, db, key_prefix):
        """Realistic flow: protect irreplaceable keys under memory
        pressure, verify with GET, then release on demand."""
        if not await has_bless(db):
            pytest.skip("BLESS requires Redis 8.12+")
        key = f"{key_prefix}:critical"
        await db.delete(key)
        await db.set(key, "do-not-evict-me")
        assert await bless.set(key) is True
        assert await bless.get(key) == ["NO-EVICT"]
        # ... memory pressure happens; the key survives ...
        assert await db.get(key) == "do-not-evict-me"
        assert await bless.clear(key) is True
        assert await bless.get(key) == []
