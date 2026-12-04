# type: ignore
"""Unit tests for ``aredis_om.model.search_shim``.

The shim reshapes RESP2-shaped RediSearch replies into the RESP3 map shape
when (and only when) redis-py would parse replies for the client as RESP3.
These tests use fake clients, so no Redis server is required.
"""

import pytest
import redis
from redis.commands.search import Search
from redis.commands.search.commands import SEARCH_CMD

from aredis_om.model.search_shim import (
    ShapeAwareSearch,
    _client_is_resp3,
    _redisvl_delete_rejected_dd,
    _reshape,
    ensure_redisvl_shims,
    shape_aware_client,
)


def py_test_mark_asyncio(f):
    return pytest.mark.asyncio(f)


def FakeClient(protocol=None):
    kwargs = {} if protocol is None else {"protocol": protocol}
    return redis.Redis(**kwargs)


FLAT_SEARCH = [1, "doc:1", ["name", "Alice"]]


class TestClientIsResp3:
    def test_protocol_3_is_resp3(self):
        assert _client_is_resp3(FakeClient(protocol=3)) is True

    def test_protocol_2_is_not_resp3(self):
        assert _client_is_resp3(FakeClient(protocol=2)) is False

    def test_default_protocol_is_resp3(self):
        assert _client_is_resp3(FakeClient(protocol=None)) is True


class TestReshape:
    def test_resp3_client_gets_map_shape(self):
        reshaped = _reshape(SEARCH_CMD, FLAT_SEARCH, FakeClient(protocol=3))
        assert reshaped["total_results"] == 1
        assert reshaped["results"][0]["id"] == "doc:1"

    def test_resp2_client_keeps_flat_shape(self):
        assert _reshape(SEARCH_CMD, FLAT_SEARCH, FakeClient(protocol=2)) == FLAT_SEARCH

    def test_map_reply_is_passed_through(self):
        raw = {"total_results": 0, "results": []}
        assert _reshape(SEARCH_CMD, raw, FakeClient(protocol=3)) is raw

    def test_unknown_command_is_passed_through(self):
        assert _reshape("FT.SUGGET", FLAT_SEARCH, FakeClient(protocol=3)) == FLAT_SEARCH

    def test_malformed_reply_is_passed_through(self):
        raw = ["not-a-number", "doc:1", []]
        assert _reshape(SEARCH_CMD, raw, FakeClient(protocol=3)) is raw


class TestShapeAwareClient:
    def test_none_is_passed_through(self):
        assert shape_aware_client(None) is None

    def test_replaces_ft_factory(self):
        client = shape_aware_client(FakeClient(protocol=3))
        assert client._om_shape_aware is True
        assert isinstance(client.ft("idx"), ShapeAwareSearch)

    def test_idempotent(self):
        client = FakeClient(protocol=3)
        first = shape_aware_client(client)
        ft_after_first = first.ft
        second = shape_aware_client(client)
        assert second is first
        assert second.ft is ft_after_first

    def test_unpatchable_client_is_returned_unchanged(self):
        class Frozen:
            __slots__ = ()

        client = Frozen()
        assert shape_aware_client(client) is client


class TestParseResultsReshaping:
    def test_parse_results_reshapes_before_base_parser(self, monkeypatch):
        captured = {}

        def fake_parse(self, cmd, res, **kwargs):
            captured["res"] = res
            return res

        monkeypatch.setattr(Search, "_parse_results", fake_parse)
        search = ShapeAwareSearch(client=FakeClient(protocol=3), index_name="idx")
        search._parse_results(SEARCH_CMD, FLAT_SEARCH)
        assert captured["res"]["total_results"] == 1

    def test_parse_results_keeps_flat_for_resp2(self, monkeypatch):
        captured = {}

        def fake_parse(self, cmd, res, **kwargs):
            captured["res"] = res
            return res

        monkeypatch.setattr(Search, "_parse_results", fake_parse)
        search = ShapeAwareSearch(client=FakeClient(protocol=2), index_name="idx")
        search._parse_results(SEARCH_CMD, FLAT_SEARCH)
        assert captured["res"] == FLAT_SEARCH


class TestDeleteRejectedDd:
    def test_matches_wrong_number_of_arguments(self):
        exc = Exception("wrong number of arguments for 'FT.DROPINDEX' command")
        assert _redisvl_delete_rejected_dd(exc) is True

    def test_matches_unknown_argument(self):
        exc = Exception("Unknown argument `DD` for FT.DROPINDEX")
        assert _redisvl_delete_rejected_dd(exc) is True

    def test_other_errors_do_not_match(self):
        assert _redisvl_delete_rejected_dd(Exception("boom")) is False


class FakeDropClient:
    def __init__(self):
        self.calls = []

    async def execute_command(self, *args):
        self.calls.append(args)
        return 1


class FakeSyncDropClient:
    def __init__(self):
        self.calls = []

    def execute_command(self, *args):
        self.calls.append(args)
        return 1


class FakeAsyncIndex:
    def __init__(self, error, client):
        self._error = error
        self._redis_client = client
        self.schema = type("Schema", (), {"index": type("Index", (), {"name": "idx"})})
        self.cleared = False
        self.cache_invalidated = False

    async def delete(self, drop=True):
        raise self._error

    async def clear(self):
        self.cleared = True

    def invalidate_sql_schema_cache(self):
        self.cache_invalidated = True


class FakeSyncIndex(FakeAsyncIndex):
    def delete(self, drop=True):
        raise self._error

    def clear(self):
        self.cleared = True


class TestDeleteShimFallback:
    @py_test_mark_asyncio
    async def test_async_retries_without_dd(self):
        from aredis_om.model.search_shim import _ensure_redisvl_delete_shim

        client = FakeDropClient()
        cls = type("AsyncIndexForShim", (FakeAsyncIndex,), {})
        _ensure_redisvl_delete_shim(cls)
        index = cls(
            Exception("wrong number of arguments for 'FT.DROPINDEX' command"), client
        )
        await cls.delete(index, drop=True)
        assert index.cleared is True
        assert client.calls == [("FT.DROPINDEX", "idx")]
        assert index.cache_invalidated is True

    @py_test_mark_asyncio
    async def test_async_reraises_unrelated_errors(self):
        from aredis_om.model.search_shim import _ensure_redisvl_delete_shim

        client = FakeDropClient()
        cls = type("AsyncIndexForShimUnrelated", (FakeAsyncIndex,), {})
        _ensure_redisvl_delete_shim(cls)
        index = cls(Exception("permission denied"), client)
        with pytest.raises(Exception, match="permission denied"):
            await cls.delete(index, drop=True)
        assert client.calls == []

    def test_sync_retries_without_dd(self):
        from aredis_om.model.search_shim import _ensure_redisvl_delete_shim

        calls = []

        class SyncClient:
            def execute_command(self, *args):
                calls.append(args)
                return 1

        cls = type("SyncIndexForShim", (FakeSyncIndex,), {})
        _ensure_redisvl_delete_shim(cls)
        index = cls(
            Exception("wrong number of arguments for 'FT.DROPINDEX' command"),
            SyncClient(),
        )
        cls.delete(index, drop=True)
        assert index.cleared is True
        assert calls == [("FT.DROPINDEX", "idx")]

    def test_shim_is_idempotent(self):
        from aredis_om.model.search_shim import _ensure_redisvl_delete_shim

        cls = type("IdempotentIndex", (FakeSyncIndex,), {})
        _ensure_redisvl_delete_shim(cls)
        patched = cls.delete
        _ensure_redisvl_delete_shim(cls)
        assert cls.delete is patched


class TestEnsureRedisvlShims:
    def test_installs_on_redisvl_and_is_idempotent(self):
        redisvl_index = pytest.importorskip("redisvl.index")
        from redisvl.redis.connection import RedisConnectionFactory

        ensure_redisvl_shims()
        first = RedisConnectionFactory.__dict__["sync_to_async_redis"]
        ensure_redisvl_shims()
        assert RedisConnectionFactory.__dict__["sync_to_async_redis"] is first
        assert RedisConnectionFactory._om_twin_shim is True
        from aredis_om.util import ASYNC_MODE

        name = ("Async" + "SearchIndex") if ASYNC_MODE else "SearchIndex"
        cls = getattr(redisvl_index, name)
        assert getattr(cls, "_om_delete_shim", False) is True


class TestReshapeCommandDispatch:
    def test_aggregate_command_is_reshaped(self):
        from redis.commands.search.commands import AGGREGATE_CMD

        reshaped = _reshape(AGGREGATE_CMD, [1, ["__key", "doc:1"]], FakeClient(3))
        assert reshaped["total_results"] == 1

    def test_info_command_is_reshaped(self):
        from redis.commands.search.commands import INFO_CMD

        reshaped = _reshape(INFO_CMD, ["index_name", "idx"], FakeClient(3))
        assert reshaped == {"index_name": "idx"}


class TestEnsureShimsImportFailure:
    def test_noop_without_redisvl(self, monkeypatch):
        import builtins

        real_import = builtins.__import__

        def fake_import(name, *args, **kwargs):
            if name.startswith("redisvl"):
                raise ImportError("no redisvl")
            return real_import(name, *args, **kwargs)

        monkeypatch.setattr(builtins, "__import__", fake_import)
        ensure_redisvl_shims()


class LazyAsyncIndex(FakeAsyncIndex):
    async def _get_client(self):
        return self._redis_client


class LazySyncIndex(FakeSyncIndex):
    def _get_client(self):
        return self._redis_client


class ClusterLikeClient(FakeDropClient):
    def get_default_node(self):
        return None


class TestDeleteFallbackBranches:
    @py_test_mark_asyncio
    async def test_async_lazy_client_is_resolved(self):
        from aredis_om.model.search_shim import _ensure_redisvl_delete_shim

        client = FakeDropClient()
        cls = type("LazyAsyncIndexShim", (LazyAsyncIndex,), {})
        _ensure_redisvl_delete_shim(cls)
        index = cls(
            Exception("wrong number of arguments for 'FT.DROPINDEX' command"), None
        )
        index._get_client = lambda: _async_return(client)
        await cls.delete(index, drop=False)
        assert client.calls == [("FT.DROPINDEX", "idx")]

    @py_test_mark_asyncio
    async def test_async_cluster_client_reraises(self):
        from aredis_om.model.search_shim import _ensure_redisvl_delete_shim

        cls = type("ClusterAsyncIndexShim", (LazyAsyncIndex,), {})
        _ensure_redisvl_delete_shim(cls)
        index = cls(
            Exception("wrong number of arguments for 'FT.DROPINDEX' command"),
            ClusterLikeClient(),
        )
        with pytest.raises(Exception, match="wrong number of arguments"):
            await cls.delete(index, drop=True)

    @py_test_mark_asyncio
    async def test_async_drop_failure_reraises_original(self):
        from aredis_om.model.search_shim import _ensure_redisvl_delete_shim

        class FailingClient(FakeDropClient):
            async def execute_command(self, *args):
                raise Exception("still broken")

        cls = type("FailingAsyncIndexShim", (LazyAsyncIndex,), {})
        _ensure_redisvl_delete_shim(cls)
        index = cls(
            Exception("wrong number of arguments for 'FT.DROPINDEX' command"),
            FailingClient(),
        )
        with pytest.raises(Exception, match="wrong number of arguments"):
            await cls.delete(index, drop=True)

    def test_sync_lazy_client_is_resolved(self):
        from aredis_om.model.search_shim import _ensure_redisvl_delete_shim

        client = FakeSyncDropClient()
        cls = type("LazySyncIndexShim", (LazySyncIndex,), {})
        _ensure_redisvl_delete_shim(cls)
        index = cls(
            Exception("wrong number of arguments for 'FT.DROPINDEX' command"), None
        )
        index._get_client = lambda: client
        cls.delete(index, drop=False)
        assert client.calls == [("FT.DROPINDEX", "idx")]

    def test_sync_cluster_client_reraises(self):
        from aredis_om.model.search_shim import _ensure_redisvl_delete_shim

        cls = type("ClusterSyncIndexShim", (LazySyncIndex,), {})
        _ensure_redisvl_delete_shim(cls)
        index = cls(
            Exception("wrong number of arguments for 'FT.DROPINDEX' command"),
            ClusterLikeClient(),
        )
        with pytest.raises(Exception, match="wrong number of arguments"):
            cls.delete(index, drop=True)

    def test_sync_drop_failure_reraises_original(self):
        from aredis_om.model.search_shim import _ensure_redisvl_delete_shim

        class FailingClient:
            def execute_command(self, *args):
                raise Exception("still broken")

        cls = type("FailingSyncIndexShim", (LazySyncIndex,), {})
        _ensure_redisvl_delete_shim(cls)
        index = cls(
            Exception("wrong number of arguments for 'FT.DROPINDEX' command"),
            FailingClient(),
        )
        with pytest.raises(Exception, match="wrong number of arguments"):
            cls.delete(index, drop=True)


async def _async_return(value):
    return value


class TestDeleteFallbackSyncUnrelatedError:
    def test_sync_reraises_unrelated_errors(self):
        from aredis_om.model.search_shim import _ensure_redisvl_delete_shim

        cls = type("SyncUnrelatedIndexShim", (FakeSyncIndex,), {})
        _ensure_redisvl_delete_shim(cls)
        index = cls(Exception("permission denied"), FakeSyncDropClient())
        with pytest.raises(Exception, match="permission denied"):
            cls.delete(index, drop=True)


class TestTwinFactoryPatch:
    def test_patched_factory_returns_shape_aware_client(self):
        ensure_redisvl_shims()
        from redisvl.redis.connection import RedisConnectionFactory

        patched = RedisConnectionFactory.__dict__["sync_to_async_redis"].__func__
        wrapped = patched(RedisConnectionFactory, redis.Redis())
        assert getattr(wrapped, "_om_shape_aware", False) is True
