# type: ignore
"""Unit tests for ListOps — arg construction, parsing, and probes.

Fake ``db`` clients only; no live Redis required. End-to-end coverage
lives in ``tests/test_list_ops.py``.
"""

import pytest

from aredis_om.model.list_ops import ListOps, _build_lmovem_args, has_lmovem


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


# ── arg building ─────────────────────────────────────────────────────────


class TestBuildArgs:
    def test_minimal(self):
        args = _build_lmovem_args(
            "LMOVEM", "src", "dst", "LEFT", "RIGHT", None, None, None
        )
        assert args == ["LMOVEM", "src", "dst", "LEFT", "RIGHT"]

    def test_count(self):
        args = _build_lmovem_args(
            "LMOVEM", "src", "dst", "LEFT", "RIGHT", 100, None, "OBO"
        )
        assert args == ["LMOVEM", "src", "dst", "LEFT", "RIGHT", "COUNT", 100, "OBO"]

    def test_exactly(self):
        args = _build_lmovem_args(
            "LMOVEM", "src", "dst", "RIGHT", "LEFT", None, 10, "OBO"
        )
        assert args == ["LMOVEM", "src", "dst", "RIGHT", "LEFT", "EXACTLY", 10, "OBO"]

    def test_sides_normalised(self):
        args = _build_lmovem_args(
            "LMOVEM", "src", "dst", "left", "right", None, None, None
        )
        assert args == ["LMOVEM", "src", "dst", "LEFT", "RIGHT"]

    def test_count_and_exactly_conflict(self):
        with pytest.raises(ValueError):
            _build_lmovem_args("LMOVEM", "src", "dst", "LEFT", "RIGHT", 1, 2, None)

    def test_selector_requires_ordering(self):
        with pytest.raises(ValueError):
            _build_lmovem_args("LMOVEM", "src", "dst", "LEFT", "RIGHT", 1, None, None)
        with pytest.raises(ValueError):
            _build_lmovem_args("LMOVEM", "src", "dst", "LEFT", "RIGHT", None, 1, None)

    def test_bad_side(self):
        with pytest.raises(ValueError):
            _build_lmovem_args("LMOVEM", "src", "dst", "UP", "RIGHT", None, None, None)

    def test_bad_ordering(self):
        with pytest.raises(ValueError):
            _build_lmovem_args(
                "LMOVEM", "src", "dst", "LEFT", "RIGHT", None, None, "FAST"
            )


# ── lmovem ───────────────────────────────────────────────────────────────


class TestLmovem:
    @py_test_mark_asyncio
    async def test_returns_elements(self):
        db = _FakeDb(return_value=[b"a", b"b"])
        result = await ListOps(db).lmovem("src", "dst", count=2, ordering="OBO")
        assert result == [b"a", b"b"]
        assert db.calls == [
            ("LMOVEM", "src", "dst", "LEFT", "RIGHT", "COUNT", 2, "OBO")
        ]

    @py_test_mark_asyncio
    async def test_exactly_nil_reply(self):
        db = _FakeDb(return_value=None)
        result = await ListOps(db).lmovem("src", "dst", exactly=10, ordering="OBO")
        assert result is None
        assert db.calls == [
            ("LMOVEM", "src", "dst", "LEFT", "RIGHT", "EXACTLY", 10, "OBO")
        ]

    @py_test_mark_asyncio
    async def test_scalar_reply_becomes_single_element(self):
        db = _FakeDb(return_value=b"only")
        assert await ListOps(db).lmovem("src", "dst") == [b"only"]


# ── blmovem ──────────────────────────────────────────────────────────────


class TestBlmovem:
    @py_test_mark_asyncio
    async def test_timeout_appended_after_sides(self):
        db = _FakeDb(return_value=[b"x"])
        result = await ListOps(db).blmovem(
            "src", "dst", "LEFT", "LEFT", timeout=2.5, exactly=1, ordering="BULK"
        )
        assert result == [b"x"]
        assert db.calls == [
            ("BLMOVEM", "src", "dst", "LEFT", "LEFT", 2.5, "EXACTLY", 1, "BULK")
        ]

    @py_test_mark_asyncio
    async def test_timeout_default_zero(self):
        db = _FakeDb(return_value=None)
        await ListOps(db).blmovem("src", "dst")
        assert db.calls == [("BLMOVEM", "src", "dst", "LEFT", "RIGHT", 0.0)]

    @py_test_mark_asyncio
    async def test_timeout_nil_reply(self):
        db = _FakeDb(return_value=None)
        assert await ListOps(db).blmovem("src", "dst", timeout=0.1) is None


# ── probe ────────────────────────────────────────────────────────────────


class TestHasLmovem:
    @py_test_mark_asyncio
    async def test_supported(self):
        db = _FakeDb(return_value=[[b"lmovem"]])
        assert await has_lmovem(db) is True

    @py_test_mark_asyncio
    async def test_unsupported_error(self):
        db = _FakeDb(side_effect=TypeError("unknown command"))
        assert await has_lmovem(db) is False


class TestBuildArgsValidation:
    def test_invalid_whereto_is_rejected(self):
        with pytest.raises(ValueError, match="whereto"):
            _build_lmovem_args(
                "LMOVEM", "src", "dst", "LEFT", "SIDEWAYS", None, None, None
            )
