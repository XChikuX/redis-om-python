# type: ignore
"""Fake-client coverage for RedisLifecycle's loop/retire/registry edges."""

import asyncio

import pytest

from aredis_om import PoolConfig, RedisLifecycle
from aredis_om.lifecycle import (
    _client_decodes,
    _live_socket,
    _otel_is_enabled,
    _retire,
    _standalone_connections,
    client as lifecycle_client,
    deactivate,
    reset_connections,
)
from aredis_om.lifecycle import activate as activate_lifecycle
from aredis_om.model.model import RedisModelError
from aredis_om.util import ASYNC_MODE


async def _run(fn, *args):
    return await fn(*args)


def run_sync(fn, *args):
    if ASYNC_MODE:
        return asyncio.run(_run(fn, *args))
    return fn(*args)


class FakeSock:
    def close(self):
        self.closed = True


class FakeConnection:
    def __init__(self, sock=None, writer=None, connected=True):
        self.is_connected = connected
        self._sock = FakeSock() if sock is None else sock
        self._writer = writer


class NoSockConnection:
    is_connected = True
    _sock = None

    def __init__(self, writer):
        self._writer = writer


class FakePool:
    def __init__(self, connections):
        self._available_connections = connections
        self._in_use_connections = []


class FakeClient:
    def __init__(self, connections=()):
        self.connection_pool = FakePool(list(connections))

    async def aclose(self):
        self.closed = True

    def close(self):
        self.closed = True


class FakeLoop:
    def __init__(self, closed=False):
        self.closed = closed
        self.tasks = []

    def is_closed(self):
        return self.closed

    def create_task(self, coro):
        self.tasks.append(coro)
        coro.close()


class TestPoolConfigModes:
    def test_explicit_cluster_mode(self):
        assert PoolConfig(mode="cluster").is_cluster is True

    def test_explicit_standalone_mode(self):
        assert PoolConfig(mode="standalone").is_cluster is False

    def test_cluster_switch_from_environment(self, monkeypatch):
        monkeypatch.setenv("REDIS_OM_URL", "redis://example:6379?cluster=true")
        assert PoolConfig().is_cluster is True

    def test_decodes_explicit_setting(self):
        assert PoolConfig(decode_responses=False).decodes() is False

    def test_decodes_extra_kwarg(self):
        assert PoolConfig(extra_kwargs={"decode_responses": False}).decodes() is False

    def test_decodes_defaults_true_without_url(self):
        assert PoolConfig().decodes() is True

    def test_decodes_url_without_parameter_is_true(self):
        assert PoolConfig("redis://example:6379").decodes() is True

    def test_decodes_url_with_parameter_is_unknown(self):
        assert (
            PoolConfig("redis://example:6379?decode_responses=false").decodes() is None
        )


class TestConnectionProbes:
    def test_standalone_connections_none_pool(self):
        assert _standalone_connections(None) == []

    def test_live_socket_detects_open_writer(self):
        class Writer:
            def is_closing(self):
                return False

        assert _live_socket(NoSockConnection(Writer())) is True

    def test_live_socket_rejects_closing_writer(self):
        class Writer:
            def is_closing(self):
                return True

        assert _live_socket(NoSockConnection(Writer())) is False

    def test_client_decodes_swallows_getter_error(self):
        class Client:
            def get_connection_kwargs(self):
                raise RuntimeError("boom")

        assert _client_decodes(Client()) is None

    def test_client_decodes_ignores_missing_setting(self):
        class Client:
            def get_connection_kwargs(self):
                return {}

        assert _client_decodes(Client()) is None


class TestRetire:
    def test_no_open_connections_is_a_noop(self):
        _retire(FakeClient(), None)

    @pytest.mark.skipif(not ASYNC_MODE, reason="loop scheduling is async-only")
    def test_schedules_close_on_live_loop(self):
        loop = FakeLoop()
        _retire(FakeClient([FakeConnection()]), loop)

        assert len(loop.tasks) == 1

    @pytest.mark.skipif(not ASYNC_MODE, reason="loop scheduling is async-only")
    def test_warns_when_loop_is_closed(self):
        with pytest.warns(ResourceWarning, match="event loop"):
            _retire(FakeClient([FakeConnection()]), FakeLoop(closed=True))


class TestRegistryEdges:
    def test_register_replacement_retires_old_client(self):
        lifecycle = RedisLifecycle(pools={})
        lifecycle.register("a", FakeClient(), close_on_exit=True)

        lifecycle.register("a", PoolConfig(url="redis://example:6379"))

        assert lifecycle._entries["a"].config is not None

    def test_bind_provider_rechecks_decoding(self):
        lifecycle = RedisLifecycle(pools={}, require_decoded=True)
        provider = lifecycle.bind("late")
        lifecycle.register(
            "late", PoolConfig(url="redis://example:6379", decode_responses=False)
        )

        with pytest.raises(ValueError, match="decode_responses=False"):
            provider()

    def test_reset_keeps_borrowed_client(self):
        external = FakeClient()
        lifecycle = RedisLifecycle(pools={})
        lifecycle.register("ext", external)

        run_sync(lifecycle.reset_connections)

        assert lifecycle.client("ext") is external

    def test_reset_closes_borrowed_client_and_resolve_explains(self):
        external = FakeClient()
        lifecycle = RedisLifecycle(pools={})
        lifecycle.register("ext", external, close_on_exit=True)

        run_sync(lifecycle.reset_connections)

        with pytest.raises(RedisModelError, match="register"):
            lifecycle.client("ext")

    def test_build_rejects_missing_borrowed_client(self):
        lifecycle = RedisLifecycle(pools={})
        lifecycle.register("ext", FakeClient())
        entry = lifecycle._entries["ext"]
        entry.client = None

        with pytest.raises(RedisModelError, match="borrowed"):
            lifecycle._build(entry, None)


class TestModuleLevelHelpers:
    def test_reset_with_active_lifecycle(self):
        lifecycle = RedisLifecycle(pools={})
        activate_lifecycle(lifecycle)
        try:
            run_sync(reset_connections)
        finally:
            deactivate(lifecycle)

    def test_client_without_active_lifecycle_raises(self):
        with pytest.raises(RedisModelError, match="No active RedisLifecycle"):
            lifecycle_client()

    def test_client_resolves_through_active_lifecycle(self):
        external = FakeClient()
        lifecycle = RedisLifecycle(pools={})
        lifecycle.register("x", external)
        activate_lifecycle(lifecycle)
        try:
            assert lifecycle_client("x") is external
        finally:
            deactivate(lifecycle)


class TestOtelDetection:
    def test_reports_enabled(self, monkeypatch):
        import redis.observability as observability

        class Instance:
            def is_enabled(self):
                return True

        monkeypatch.setattr(
            observability, "get_observability_instance", lambda: Instance()
        )

        assert _otel_is_enabled() is True

    def test_import_error_is_false(self, monkeypatch):
        import redis.observability as observability

        def boom():
            raise ImportError("no observability")

        monkeypatch.setattr(observability, "get_observability_instance", boom)

        assert _otel_is_enabled() is False
