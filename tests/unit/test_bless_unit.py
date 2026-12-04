# type: ignore
"""Unit tests for BlessOps — arg construction and reply parsing.

Uses fake ``db`` clients so no live Redis is required.

End-to-end coverage lives in ``tests/test_bless.py``.
"""

import pytest

from aredis_om.model.bless import BlessOps, has_bless


def py_test_mark_asyncio(f):
    return pytest.mark.asyncio(f)


# ── fake client ──────────────────────────────────────────────────────────


class _FakeDb:
    def __init__(self, *, return_value=None, side_effect=None):
        self.calls = []
        self._return_value = return_value
        self._side_effect = side_effect

    async def execute_command(self, *args):
        self.calls.append(args)
        if self._side_effect is not None:
            raise self._side_effect
        return self._return_value


# ── write operations ─────────────────────────────────────────────────────


class TestSet:
    @py_test_mark_asyncio
    async def test_default_flag(self):
        db = _FakeDb(return_value=1)
        bless = BlessOps(db)
        assert await bless.set("k") is True
        assert db.calls == [("BLESS", "SET", "k", "NO-EVICT")]

    @py_test_mark_asyncio
    async def test_idempotent_false(self):
        db = _FakeDb(return_value=0)
        bless = BlessOps(db)
        assert await bless.set("k") is False

    @py_test_mark_asyncio
    async def test_custom_flag(self):
        db = _FakeDb(return_value=1)
        bless = BlessOps(db)
        assert await bless.set("k", "NO-EVICT") is True
        assert db.calls == [("BLESS", "SET", "k", "NO-EVICT")]


class TestClear:
    @py_test_mark_asyncio
    async def test_clear(self):
        db = _FakeDb(return_value=1)
        bless = BlessOps(db)
        assert await bless.clear("k") is True
        assert db.calls == [("BLESS", "CLEAR", "k", "NO-EVICT")]

    @py_test_mark_asyncio
    async def test_idempotent_false(self):
        db = _FakeDb(return_value=0)
        bless = BlessOps(db)
        assert await bless.clear("k") is False


# ── read operations ──────────────────────────────────────────────────────


class TestGet:
    @py_test_mark_asyncio
    async def test_flags(self):
        db = _FakeDb(return_value=["NO-EVICT"])
        bless = BlessOps(db)
        assert await bless.get("k") == ["NO-EVICT"]
        assert db.calls == [("BLESS", "GET", "k")]

    @py_test_mark_asyncio
    async def test_no_flags(self):
        db = _FakeDb(return_value=[])
        bless = BlessOps(db)
        assert await bless.get("k") == []

    @py_test_mark_asyncio
    async def test_none_reply(self):
        db = _FakeDb(return_value=None)
        bless = BlessOps(db)
        assert await bless.get("k") == []

    @py_test_mark_asyncio
    async def test_bytes_reply(self):
        db = _FakeDb(return_value=[b"NO-EVICT"])
        bless = BlessOps(db)
        assert await bless.get("k") == ["NO-EVICT"]

    @py_test_mark_asyncio
    async def test_scalar_bytes_reply(self):
        db = _FakeDb(return_value=b"NO-EVICT")
        bless = BlessOps(db)
        assert await bless.get("k") == ["NO-EVICT"]


class TestScan:
    @py_test_mark_asyncio
    async def test_full_page(self):
        db = _FakeDb(return_value=["17", ["k1", "k2"]])
        bless = BlessOps(db)
        cursor, keys = await bless.scan()
        assert cursor == 17
        assert keys == ["k1", "k2"]
        assert db.calls == [("BLESS", "SCAN", 0, "NO-EVICT")]

    @py_test_mark_asyncio
    async def test_complete_iteration(self):
        db = _FakeDb(return_value=["0", ["k1"]])
        bless = BlessOps(db)
        cursor, keys = await bless.scan()
        assert cursor == 0
        assert keys == ["k1"]

    @py_test_mark_asyncio
    async def test_with_count(self):
        db = _FakeDb(return_value=["0", ["k1"]])
        bless = BlessOps(db)
        await bless.scan(5, count=10)
        assert db.calls == [("BLESS", "SCAN", 5, "NO-EVICT", "COUNT", 10)]

    @py_test_mark_asyncio
    async def test_bytes_cursor_and_keys(self):
        db = _FakeDb(return_value=[b"3", [b"k1", b"k2"]])
        bless = BlessOps(db)
        cursor, keys = await bless.scan()
        assert cursor == 3
        assert keys == ["k1", "k2"]

    @py_test_mark_asyncio
    async def test_int_cursor(self):
        db = _FakeDb(return_value=[3, ["k1"]])
        bless = BlessOps(db)
        cursor, keys = await bless.scan()
        assert cursor == 3
        assert keys == ["k1"]

    @py_test_mark_asyncio
    async def test_missing_keys_part(self):
        # Defensive: a reply without the keys element.
        db = _FakeDb(return_value=["0"])
        bless = BlessOps(db)
        cursor, keys = await bless.scan()
        assert cursor == 0
        assert keys == []

    @py_test_mark_asyncio
    async def test_empty_reply(self):
        db = _FakeDb(return_value=[])
        bless = BlessOps(db)
        assert await bless.scan() == (0, [])


# ── has_bless probe ──────────────────────────────────────────────────────


class TestHasBless:
    @py_test_mark_asyncio
    async def test_true_on_known_command(self):
        db = _FakeDb(return_value={"bless": {"name": "bless"}})
        assert await has_bless(db) is True
        assert db.calls == [("COMMAND", "INFO", "bless")]

    @py_test_mark_asyncio
    async def test_false_on_parser_error(self):
        db = _FakeDb(side_effect=TypeError("'NoneType' object is not subscriptable"))
        assert await has_bless(db) is False

    @py_test_mark_asyncio
    async def test_false_on_empty_reply(self):
        db = _FakeDb(return_value={})
        assert await has_bless(db) is False
