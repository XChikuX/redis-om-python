# type: ignore
"""Unit tests for BitmapOps.bitrange_int_array (BITRANGEINTARRAY).

Uses fake ``db`` clients so no live Redis is required. The BITOP
variants are covered end-to-end in ``tests/test_bitmap.py``.
"""

import pytest

from aredis_om.model.bitmap import (
    BitmapOps,
    _parse_ints,
    has_bitrange_int_array,
    has_bitmap_ops,
)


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


# ── arg construction ─────────────────────────────────────────────────────


class TestBitrangeIntArrayArgs:
    @py_test_mark_asyncio
    async def test_minimal(self):
        db = _FakeDb(return_value=[0, 3])
        ops = BitmapOps(db)
        out = await ops.bitrange_int_array("k", 0, 0)
        assert out == [0, 3]
        assert db.calls == [("BITRANGEINTARRAY", "k", 0, 0)]

    @py_test_mark_asyncio
    async def test_unit_byte(self):
        db = _FakeDb(return_value=[])
        ops = BitmapOps(db)
        await ops.bitrange_int_array("k", 0, 1, unit="BYTE")
        assert db.calls == [("BITRANGEINTARRAY", "k", 0, 1, "BYTE")]

    @py_test_mark_asyncio
    async def test_unit_bit(self):
        db = _FakeDb(return_value=[])
        ops = BitmapOps(db)
        await ops.bitrange_int_array("k", 0, 7, unit="BIT")
        assert db.calls == [("BITRANGEINTARRAY", "k", 0, 7, "BIT")]

    @py_test_mark_asyncio
    async def test_unit_case_insensitive(self):
        db = _FakeDb(return_value=[])
        ops = BitmapOps(db)
        await ops.bitrange_int_array("k", 0, 7, unit="bit")
        assert db.calls == [("BITRANGEINTARRAY", "k", 0, 7, "BIT")]

    @py_test_mark_asyncio
    async def test_invalid_unit(self):
        ops = BitmapOps(_FakeDb())
        with pytest.raises(ValueError, match="unit"):
            await ops.bitrange_int_array("k", 0, 0, unit="KILO")

    @py_test_mark_asyncio
    async def test_limit(self):
        db = _FakeDb(return_value=[0])
        ops = BitmapOps(db)
        await ops.bitrange_int_array("k", 0, 0, limit=100)
        assert db.calls == [("BITRANGEINTARRAY", "k", 0, 0, "LIMIT", 100)]

    @py_test_mark_asyncio
    async def test_zeros(self):
        db = _FakeDb(return_value=[1, 2])
        ops = BitmapOps(db)
        await ops.bitrange_int_array("k", 0, 0, zeros=True)
        assert db.calls == [("BITRANGEINTARRAY", "k", 0, 0, "ZEROS")]

    @py_test_mark_asyncio
    async def test_all_options(self):
        db = _FakeDb(return_value=[])
        ops = BitmapOps(db)
        await ops.bitrange_int_array("k", 2, 5, unit="BIT", limit=10, zeros=True)
        assert db.calls == [
            ("BITRANGEINTARRAY", "k", 2, 5, "BIT", "LIMIT", 10, "ZEROS")
        ]

    @py_test_mark_asyncio
    async def test_negative_indexes(self):
        db = _FakeDb(return_value=[0])
        ops = BitmapOps(db)
        await ops.bitrange_int_array("k", -1, -1)
        assert db.calls == [("BITRANGEINTARRAY", "k", -1, -1)]


# ── reply parsing ────────────────────────────────────────────────────────


class TestBitrangeIntArrayParsing:
    @py_test_mark_asyncio
    async def test_string_elements(self):
        db = _FakeDb(return_value=["0", "3", "5"])
        ops = BitmapOps(db)
        assert await ops.bitrange_int_array("k", 0, 0) == [0, 3, 5]

    @py_test_mark_asyncio
    async def test_bytes_elements(self):
        db = _FakeDb(return_value=[b"0", b"3"])
        ops = BitmapOps(db)
        assert await ops.bitrange_int_array("k", 0, 0) == [0, 3]

    @py_test_mark_asyncio
    async def test_none_reply(self):
        db = _FakeDb(return_value=None)
        ops = BitmapOps(db)
        assert await ops.bitrange_int_array("k", 0, 0) == []

    @py_test_mark_asyncio
    async def test_empty_reply(self):
        db = _FakeDb(return_value=[])
        ops = BitmapOps(db)
        assert await ops.bitrange_int_array("k", 0, 0) == []


# ── _parse_ints helper ───────────────────────────────────────────────────


class TestParseInts:
    def test_ints(self):
        assert _parse_ints([1, 2, 3]) == [1, 2, 3]

    def test_bytes(self):
        assert _parse_ints([b"7"]) == [7]

    def test_strings(self):
        assert _parse_ints(["9"]) == [9]

    def test_none(self):
        assert _parse_ints(None) == []

    def test_scalar(self):
        assert _parse_ints("4") == [4]


# ── has_bitrange_int_array probe ─────────────────────────────────────────


class TestHasBitrangeIntArray:
    @py_test_mark_asyncio
    async def test_true_on_known_command(self):
        db = _FakeDb(return_value={"bitrangeintarray": {"name": "bitrangeintarray"}})
        assert await has_bitrange_int_array(db) is True
        assert db.calls == [("COMMAND", "INFO", "bitrangeintarray")]

    @py_test_mark_asyncio
    async def test_false_on_parser_error(self):
        db = _FakeDb(side_effect=TypeError("'NoneType' object is not subscriptable"))
        assert await has_bitrange_int_array(db) is False

    @py_test_mark_asyncio
    async def test_false_on_empty_reply(self):
        db = _FakeDb(return_value={})
        assert await has_bitrange_int_array(db) is False


class TestHasBitmapOps:
    @py_test_mark_asyncio
    async def test_true_when_diff_is_accepted(self):
        class _DeletableDb(_FakeDb):
            async def delete(self, *keys):
                self.calls.append(keys)

        db = _DeletableDb(return_value=0)
        assert await has_bitmap_ops(db) is True
        assert db.calls[0] == ("BITOP", "DIFF", "__bitmap_probe__", "__a__", "__b__")
        assert db.calls[1] == ("__bitmap_probe__", "__a__", "__b__")

    @py_test_mark_asyncio
    async def test_false_when_server_rejects_diff(self):
        db = _FakeDb(side_effect=RuntimeError("ERR unknown BITOP op"))
        assert await has_bitmap_ops(db) is False
