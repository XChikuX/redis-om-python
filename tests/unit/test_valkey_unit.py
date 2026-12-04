"""Unit tests for the public Valkey detection helpers."""

import pytest

from aredis_om import clear_valkey_cache, is_valkey, server_info
from aredis_om.model.valkey import is_valkey_optional


def py_test_mark_asyncio(f):
    return pytest.mark.asyncio(f)


class InfoClient:
    def __init__(self, reply=None, error=None):
        self.reply = reply
        self.error = error
        self.calls = 0

    async def execute_command(self, *args):
        self.calls += 1
        if self.error is not None:
            raise self.error
        return self.reply


class TestServerInfo:
    @py_test_mark_asyncio
    async def test_resp3_map_reply(self):
        client = InfoClient({"valkey_version": "9.2.1", "redis_version": "7.2.4"})
        info = await server_info(client)
        assert info == {"valkey_version": "9.2.1", "redis_version": "7.2.4"}

    @py_test_mark_asyncio
    async def test_resp3_map_reply_drops_nested_values(self):
        client = InfoClient({"valkey_version": "9.2.1", "nested": [1, 2]})
        assert await server_info(client) == {"valkey_version": "9.2.1"}

    @py_test_mark_asyncio
    async def test_flat_list_reply(self):
        client = InfoClient(
            [b"# Server", b"redis_version:8.10.3", b"valkey_version:9.2.1"]
        )
        assert await server_info(client) == {
            "redis_version": "8.10.3",
            "valkey_version": "9.2.1",
        }

    @py_test_mark_asyncio
    async def test_flat_list_reply_ignores_malformed_entries(self):
        client = InfoClient([b"no-colon-here", 42, b"a:b"])
        assert await server_info(client) == {"a": "b"}

    @py_test_mark_asyncio
    async def test_execute_error_returns_empty_dict(self):
        client = InfoClient(error=RuntimeError("INFO disabled"))
        assert await server_info(client) == {}

    @py_test_mark_asyncio
    async def test_unexpected_reply_type_returns_empty_dict(self):
        client = InfoClient(reply="not-a-reply")
        assert await server_info(client) == {}


class TestIsValkey:
    @pytest.fixture(autouse=True)
    def clean_cache(self):
        clear_valkey_cache()
        yield
        clear_valkey_cache()

    @py_test_mark_asyncio
    async def test_true_when_valkey_version_present(self):
        client = InfoClient({"valkey_version": "9.2.1"})
        assert await is_valkey(client) is True

    @py_test_mark_asyncio
    async def test_undecoded_bytes_reply_is_recognised(self):
        client = InfoClient({b"valkey_version": b"9.2.1"})
        assert await server_info(client) == {"valkey_version": "9.2.1"}
        assert await is_valkey(client) is True

    @py_test_mark_asyncio
    async def test_false_for_redis(self):
        client = InfoClient({"redis_version": "8.12.0"})
        assert await is_valkey(client) is False

    @py_test_mark_asyncio
    async def test_result_is_cached_per_client(self):
        client = InfoClient({"valkey_version": "9.2.1"})
        assert await is_valkey(client) is True
        assert await is_valkey(client) is True
        assert client.calls == 1

    @py_test_mark_asyncio
    async def test_clear_cache_forces_reprobe(self):
        client = InfoClient({"valkey_version": "9.2.1"})
        assert await is_valkey(client) is True
        clear_valkey_cache()
        assert await is_valkey(client) is True
        assert client.calls == 2

    @py_test_mark_asyncio
    async def test_failed_probe_is_not_valkey(self):
        client = InfoClient(error=RuntimeError("boom"))
        assert await is_valkey(client) is False

    @py_test_mark_asyncio
    async def test_unhashable_client_is_tolerated(self):
        class UnhashableClient(InfoClient):
            __hash__ = None

        client = UnhashableClient({"valkey_version": "9.2.1"})
        assert await is_valkey(client) is True
        assert await is_valkey(client) is True
        assert client.calls == 2


class TestIsValkeyOptional:
    @pytest.fixture(autouse=True)
    def clean_cache(self):
        clear_valkey_cache()
        yield
        clear_valkey_cache()

    @py_test_mark_asyncio
    async def test_returns_none_when_detection_raises(self, monkeypatch):
        from aredis_om.model import valkey as valkey_module

        async def boom(conn):
            raise RuntimeError("boom")

        monkeypatch.setattr(valkey_module, "is_valkey", boom)
        assert await valkey_module.is_valkey_optional(object()) is None
