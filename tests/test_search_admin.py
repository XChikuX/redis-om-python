# type: ignore
"""Integration tests for search_admin (FT.ALIASLIST — RediSearch 8.10+).

Skips when the search module is missing or predates FT.ALIASLIST.
"""

import pytest

from aredis_om import get_redis_connection
from aredis_om.model.search_admin import has_ft_aliaslist, list_index_aliases
from aredis_om.model.resp3_shim import ft_info

from .conftest import py_test_mark_asyncio


@pytest.fixture
def db():
    return get_redis_connection()


class TestListIndexAliases:
    @py_test_mark_asyncio
    async def test_no_aliases(self, db, key_prefix):
        if not await has_ft_aliaslist(db):
            pytest.skip("FT.ALIASLIST requires a search module with alias list support")
        physical = f"{key_prefix}:no_alias_probe"
        await db.execute_command(
            "FT.CREATE",
            physical,
            "ON",
            "HASH",
            "PREFIX",
            "1",
            f"{key_prefix}:noalias:",
            "SCHEMA",
            "name",
            "TEXT",
        )
        try:
            aliases = await list_index_aliases(db, physical)
            assert isinstance(aliases, (list, tuple))
            assert len(aliases) == 0
        finally:
            try:
                await db.execute_command("FT.DROPINDEX", physical)
            except Exception:
                pass

    @py_test_mark_asyncio
    async def test_alias_fan_out(self, db, key_prefix):
        if not await has_ft_aliaslist(db):
            pytest.skip("FT.ALIASLIST requires a search module with alias list support")
        physical = f"{key_prefix}:alias_probe"
        alias_a = f"{key_prefix}:alias_a"
        alias_b = f"{key_prefix}:alias_b"
        await db.execute_command(
            "FT.CREATE",
            physical,
            "ON",
            "HASH",
            "PREFIX",
            "1",
            f"{key_prefix}:doc:",
            "SCHEMA",
            "name",
            "TEXT",
        )
        try:
            await db.execute_command("FT.ALIASADD", alias_a, physical)
            try:
                await db.execute_command("FT.ALIASADD", alias_b, physical)
                try:
                    aliases = set(await list_index_aliases(db, physical))
                    assert aliases == {alias_a, alias_b} or aliases == {
                        alias_a.encode(),
                        alias_b.encode(),
                    }
                    # Reverse direction: the alias resolves to the index.
                    info = await ft_info(db, alias_a)
                    assert (
                        info.get("index_name") == physical
                        or info.get(b"index_name") == physical.encode()
                    )
                finally:
                    await db.execute_command("FT.ALIASDEL", alias_b)
            finally:
                await db.execute_command("FT.ALIASDEL", alias_a)
        finally:
            try:
                await db.execute_command("FT.DROPINDEX", physical)
            except Exception:
                pass


class TestProbe:
    @py_test_mark_asyncio
    async def test_has_ft_aliaslist_bool(self, db):
        result = await has_ft_aliaslist(db)
        assert isinstance(result, bool)
