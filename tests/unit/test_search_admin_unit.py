# type: ignore
"""Unit tests for search_admin (FT.ALIASLIST) — parsing and probes.

Fake ``db`` clients only; no live Redis required. End-to-end coverage
lives in ``tests/test_search_admin.py``.
"""

import pytest

from aredis_om.model.search_admin import has_ft_aliaslist, list_index_aliases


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


class TestListIndexAliases:
    @py_test_mark_asyncio
    async def test_basic(self):
        db = _FakeDb(return_value=[b"products", b"products-readonly"])
        result = await list_index_aliases(db, "products__v3f2a91c0")
        assert result == [b"products", b"products-readonly"]
        assert db.calls == [("FT.ALIASLIST", "products__v3f2a91c0")]

    @py_test_mark_asyncio
    async def test_empty_alias_list(self):
        db = _FakeDb(return_value=[])
        assert await list_index_aliases(db, "idx") == []

    @py_test_mark_asyncio
    async def test_nil_reply(self):
        db = _FakeDb(return_value=None)
        assert await list_index_aliases(db, "idx") == []

    @py_test_mark_asyncio
    async def test_scalar_reply(self):
        db = _FakeDb(return_value=b"single-alias")
        assert await list_index_aliases(db, "idx") == ["single-alias"]

    @py_test_mark_asyncio
    async def test_str_scalar_reply(self):
        db = _FakeDb(return_value="single-alias")
        assert await list_index_aliases(db, "idx") == ["single-alias"]


class TestHasFtAliaslist:
    @py_test_mark_asyncio
    async def test_supported(self):
        db = _FakeDb(return_value=[[b"ft.aliaslist"]])
        assert await has_ft_aliaslist(db) is True

    @py_test_mark_asyncio
    async def test_unsupported_nil(self):
        db = _FakeDb(return_value=[None])
        assert await has_ft_aliaslist(db) is False

    @py_test_mark_asyncio
    async def test_unsupported_error(self):
        db = _FakeDb(side_effect=TypeError("unknown command"))
        assert await has_ft_aliaslist(db) is False
