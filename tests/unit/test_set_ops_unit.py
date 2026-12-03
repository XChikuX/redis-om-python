# type: ignore
"""Unit tests for SetOps — arg construction, parsing, and probes.

Fake ``db`` clients only; no live Redis required. End-to-end coverage
lives in ``tests/test_set_ops.py``.
"""

import pytest

from aredis_om.model.set_ops import SetOps, has_saddex


def py_test_mark_asyncio(f):
    return pytest.mark.asyncio(f)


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


# ── sunion_card ──────────────────────────────────────────────────────────


class TestSunionCard:
    @py_test_mark_asyncio
    async def test_basic(self):
        db = _FakeDb(return_value=7)
        ops = SetOps(db)
        assert await ops.sunion_card("a", "b") == 7
        assert db.calls == [("SUNIONCARD", 2, "a", "b")]

    @py_test_mark_asyncio
    async def test_approx_and_limit(self):
        db = _FakeDb(return_value=100)
        ops = SetOps(db)
        await ops.sunion_card("a", "b", "c", approx=True, limit=100)
        assert db.calls == [("SUNIONCARD", 3, "a", "b", "c", "APPROX", "LIMIT", 100)]

    @py_test_mark_asyncio
    async def test_requires_two_keys(self):
        ops = SetOps(_FakeDb())
        with pytest.raises(ValueError):
            await ops.sunion_card("only-one")

    @py_test_mark_asyncio
    async def test_bytes_reply(self):
        db = _FakeDb(return_value=b"12")
        assert await SetOps(db).sunion_card("a", "b") == 12


# ── sdiff_card ───────────────────────────────────────────────────────────


class TestSdiffCard:
    @py_test_mark_asyncio
    async def test_basic(self):
        db = _FakeDb(return_value=3)
        ops = SetOps(db)
        assert await ops.sdiff_card("a", "b", "c") == 3
        assert db.calls == [("SDIFFCARD", 3, "a", "b", "c")]

    @py_test_mark_asyncio
    async def test_limit(self):
        db = _FakeDb(return_value=5)
        await SetOps(db).sdiff_card("a", "b", limit=5)
        assert db.calls == [("SDIFFCARD", 2, "a", "b", "LIMIT", 5)]

    @py_test_mark_asyncio
    async def test_requires_two_keys(self):
        ops = SetOps(_FakeDb())
        with pytest.raises(ValueError):
            await ops.sdiff_card("only-one")


# ── saddex ───────────────────────────────────────────────────────────────


class TestSaddexArgs:
    @py_test_mark_asyncio
    async def test_minimal(self):
        db = _FakeDb(return_value=1)
        ops = SetOps(db)
        assert await ops.saddex("s", "m1") is True
        assert db.calls == [("SADDEX", "s", "MEMBERS", 1, "m1")]

    @py_test_mark_asyncio
    async def test_ex_and_condition(self):
        db = _FakeDb(return_value=1)
        ops = SetOps(db)
        await ops.saddex("s", "a", "b", condition="mnx", ex=60)
        assert db.calls == [("SADDEX", "s", "MNX", "EX", 60, "MEMBERS", 2, "a", "b")]

    @py_test_mark_asyncio
    async def test_px(self):
        db = _FakeDb(return_value=1)
        await SetOps(db).saddex("s", "a", px=1500)
        assert db.calls == [("SADDEX", "s", "PX", 1500, "MEMBERS", 1, "a")]

    @py_test_mark_asyncio
    async def test_exat(self):
        db = _FakeDb(return_value=1)
        await SetOps(db).saddex("s", "a", exat=1700000000)
        assert db.calls == [("SADDEX", "s", "EXAT", 1700000000, "MEMBERS", 1, "a")]

    @py_test_mark_asyncio
    async def test_pxat(self):
        db = _FakeDb(return_value=1)
        await SetOps(db).saddex("s", "a", pxat=1700000000000)
        assert db.calls == [("SADDEX", "s", "PXAT", 1700000000000, "MEMBERS", 1, "a")]

    @py_test_mark_asyncio
    async def test_keepttl(self):
        db = _FakeDb(return_value=1)
        await SetOps(db).saddex("s", "a", keepttl=True)
        assert db.calls == [("SADDEX", "s", "KEEPTTL", "MEMBERS", 1, "a")]

    @py_test_mark_asyncio
    async def test_condition_lowercase_normalised(self):
        db = _FakeDb(return_value=1)
        await SetOps(db).saddex("s", "a", condition="Mxx")
        assert db.calls[0][2] == "MXX"

    @py_test_mark_asyncio
    async def test_returns_false_on_zero(self):
        db = _FakeDb(return_value=0)
        assert await SetOps(db).saddex("s", "a", condition="mxx") is False

    @py_test_mark_asyncio
    async def test_requires_member(self):
        ops = SetOps(_FakeDb())
        with pytest.raises(ValueError):
            await ops.saddex("s")

    @py_test_mark_asyncio
    async def test_rejects_conflicting_expirations(self):
        ops = SetOps(_FakeDb())
        with pytest.raises(ValueError):
            await ops.saddex("s", "a", ex=10, px=100)
        with pytest.raises(ValueError):
            await ops.saddex("s", "a", ex=10, keepttl=True)

    @py_test_mark_asyncio
    async def test_rejects_unknown_condition(self):
        ops = SetOps(_FakeDb())
        with pytest.raises(ValueError):
            await ops.saddex("s", "a", condition="bogus")


# ── probe ────────────────────────────────────────────────────────────────


class TestHasSaddex:
    @py_test_mark_asyncio
    async def test_supported(self):
        db = _FakeDb(return_value=[[b"saddex"]])
        assert await has_saddex(db) is True

    @py_test_mark_asyncio
    async def test_unsupported_nil_reply(self):
        db = _FakeDb(return_value=[None])
        assert await has_saddex(db) is False

    @py_test_mark_asyncio
    async def test_unsupported_error(self):
        db = _FakeDb(side_effect=TypeError("unknown command"))
        assert await has_saddex(db) is False
