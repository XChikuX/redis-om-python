"""Tests for the opt-in connection registry and lifecycle manager.

Unit tests need no Redis. Integration tests use the suite's ``redis`` URL.
"""

import asyncio
import os
import warnings
from unittest import mock

import aredis_om
import pytest

from aredis_om import (
    Field,
    HashModel,
    PoolConfig,
    RedisLifecycle,
    get_active,
    get_redis_connection,
)
from aredis_om.lifecycle import _pool_has_connections, aclose_client
from aredis_om.util import ASYNC_MODE

from .conftest import redis_url


async def _run(fn, *args):
    """Drive a coroutine function in either flavour."""
    return await fn(*args)


def run_sync(fn, *args):
    """Run an async callable to completion; call it directly in sync mode."""
    if ASYNC_MODE:
        return asyncio.run(_run(fn, *args))
    return fn(*args)


class UnitRegistry:
    @pytest.fixture
    def registry(self):
        lifecycle = RedisLifecycle(pools={})
        yield lifecycle
        aredis_om.lifecycle.deactivate(lifecycle)


def _model(database, name="UnitModel"):
    namespace = {
        "__annotations__": {"name": str},
        "name": Field(index=True),
        "Meta": type("Meta", (), {"database": database}),
    }
    return type(name, (HashModel,), namespace)


class TestPoolConfig:
    def test_command_preset_sets_bounded_timeouts(self):
        config = PoolConfig.command()
        assert config.kwargs["socket_timeout"] == 2.0
        assert config.kwargs["socket_connect_timeout"] == 1.0
        assert config.kwargs["health_check_interval"] == 30
        retry = config.kwargs["retry"]
        assert retry._retries == 3

    def test_blocking_preset_has_no_socket_timeout(self):
        assert PoolConfig.blocking().kwargs["socket_timeout"] is None

    def test_overrides_win_over_preset(self):
        config = PoolConfig.command(socket_timeout=9.0)
        assert config.kwargs["socket_timeout"] == 9.0

    def test_defaults_are_owned_and_closed(self):
        config = PoolConfig()
        assert config.owned is True
        assert config.close_on_exit is None


class TestOwnership(UnitRegistry):
    def test_passed_in_client_is_borrowed(self):
        client = object()
        lifecycle = RedisLifecycle(pools={})
        lifecycle.register("ext", client)
        entry = lifecycle._entries["ext"]
        assert entry.borrowed is True
        assert entry.owned is False
        assert entry.close_on_exit is False

    def test_close_on_exit_overrides_borrowed(self):
        lifecycle = RedisLifecycle(pools={})
        lifecycle.register("ext", object(), close_on_exit=True)
        assert lifecycle._entries["ext"].close_on_exit is True

    def test_config_ownership_can_be_relinquished(self):
        lifecycle = RedisLifecycle(pools={})
        lifecycle.register("c", PoolConfig(owned=False))
        entry = lifecycle._entries["c"]
        assert entry.owned is False
        assert entry.close_on_exit is False

    def test_unknown_alias_raises(self, registry):
        from aredis_om.model.model import RedisModelError

        with pytest.raises(RedisModelError, match="No pool registered under 'nope'"):
            registry.client("nope")

    def test_register_replaces_existing_alias(self, registry):
        registry.register("a", object())
        second = object()
        registry.register("a", second)
        assert registry.client("a") is second


class TestLaziness(UnitRegistry):
    def test_construction_opens_no_sockets(self):
        lifecycle = RedisLifecycle(
            pools={"d": PoolConfig(url="redis://127.0.0.1:59999")}
        )
        assert lifecycle._entries["d"].client is None

    @pytest.mark.skipif(
        not ASYNC_MODE, reason="async RedisCluster is lazy; sync connects eagerly"
    )
    def test_cluster_build_is_lazy(self):
        lifecycle = RedisLifecycle(
            pools={"c": PoolConfig(url="redis://127.0.0.1:59999?cluster=true")}
        )
        client = lifecycle.client("c")
        assert type(client).__name__ == "RedisCluster"
        assert not _pool_has_connections(client)

    def test_bind_does_not_resolve(self, registry):
        provider = registry.bind("missing")
        with pytest.raises(Exception, match="No pool registered"):
            provider()


class TestAliases(UnitRegistry):
    def test_string_alias_needs_active_lifecycle(self):
        model = _model("default", "AliasNoActive")
        from aredis_om.model.model import RedisModelError

        with pytest.raises(RedisModelError, match="needs an active RedisLifecycle"):
            model.db()

    def test_string_alias_resolves_through_active_lifecycle(self, registry):
        import aredis_om.lifecycle as lifecycle_module

        registry.register("default", object())
        lifecycle_module.activate(registry)
        sentinel = registry._entries["default"].client
        assert _model("default", "AliasActive").db() is sentinel

    def test_startup_activates_and_shutdown_deactivates(self, registry):
        run_sync(registry.startup)
        assert get_active() is registry
        run_sync(registry.shutdown)
        assert get_active() is None


class TestGuards:
    @pytest.mark.skipif(not ASYNC_MODE, reason="event-loop guard is async-only")
    def test_loop_change_recreates_owned_client(self):
        lifecycle = RedisLifecycle(pools={"d": PoolConfig(url=redis_url())})
        model = _model(lifecycle.bind("d"), "LoopOwned")
        seen = []

        async def once(tag):
            seen.append(lifecycle.client("d"))
            obj = await model(name=tag).save()
            return (await model.get(obj.pk)).name == tag

        assert run_sync(once, "one")
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            assert run_sync(once, "two")
        assert seen[1] is not seen[0]
        assert any(issubclass(w.category, ResourceWarning) for w in caught)

    def test_reset_connections_lets_pool_survive_loop_change(self):
        lifecycle = RedisLifecycle(pools={"d": PoolConfig(url=redis_url())})
        closed = []

        async def first():
            await lifecycle.startup()
            client = lifecycle.client("d")
            await client.ping()
            await lifecycle.reset_connections()
            closed.append(not _pool_has_connections(client))

        run_sync(first)
        assert closed == [True]

        async def second():
            with warnings.catch_warnings():
                warnings.simplefilter("error", ResourceWarning)
                await lifecycle.client("d").ping()
                await lifecycle.shutdown()

        run_sync(second)

    @pytest.mark.skipif(not ASYNC_MODE, reason="event-loop guard is async-only")
    def test_borrowed_client_raises_after_loop_change(self):
        external = get_redis_connection(url=redis_url())
        lifecycle = RedisLifecycle(pools={})
        lifecycle.register("ext", external)
        model = _model(lifecycle.bind("ext"), "LoopBorrowed")
        from aredis_om.model.model import RedisModelError

        async def warm():
            await lifecycle.startup()
            await model(name="w").save()

        run_sync(warm)
        with pytest.raises(RedisModelError, match="event-loop change"):
            with warnings.catch_warnings():
                warnings.simplefilter("ignore", ResourceWarning)
                run_sync(model(name="x").save)
        run_sync(lifecycle.shutdown)

    def test_pid_change_recreates_owned_client(self):
        lifecycle = RedisLifecycle(pools={"d": PoolConfig(url=redis_url())})

        async def warm():
            await lifecycle.startup()
            await lifecycle.client("d").ping()

        run_sync(warm)
        original = lifecycle.client("d")
        with mock.patch("aredis_om.lifecycle.os.getpid", return_value=os.getpid() + 1):
            with warnings.catch_warnings():
                warnings.simplefilter("ignore", ResourceWarning)
                replaced = lifecycle.client("d")
        assert replaced is not original
        run_sync(lifecycle.shutdown)

    def test_borrowed_client_raises_after_pid_change(self):
        external = get_redis_connection(url=redis_url())
        lifecycle = RedisLifecycle(pools={})
        lifecycle.register("ext", external)
        from aredis_om.model.model import RedisModelError

        async def warm():
            await lifecycle.startup()
            await external.ping()

        run_sync(warm)
        with mock.patch("aredis_om.lifecycle.os.getpid", return_value=os.getpid() + 1):
            with pytest.raises(RedisModelError, match="a fork"):
                lifecycle.client("ext")
        run_sync(lifecycle.shutdown)

    def test_unused_client_is_adopted_across_loops(self):
        lifecycle = RedisLifecycle(pools={"d": PoolConfig(url=redis_url())})
        client = lifecycle.client("d")

        async def use():
            await lifecycle.startup()
            return lifecycle.client("d")

        run_sync(use)
        run_sync(use)
        assert lifecycle.client("d") is client
        run_sync(lifecycle.shutdown)


class TestStrictMode:
    def test_strict_warns_once_for_untracked_pool(self):
        lifecycle = RedisLifecycle(pools={}, strict=True)
        run_sync(lifecycle.startup)
        try:
            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always")
                get_redis_connection(url=redis_url())
                get_redis_connection(url=redis_url())
        finally:
            run_sync(lifecycle.shutdown)
        messages = [w for w in caught if "untracked pool" in str(w.message)]
        assert len(messages) == 1

    def test_non_strict_is_silent(self):
        lifecycle = RedisLifecycle(pools={})
        run_sync(lifecycle.startup)
        try:
            with warnings.catch_warnings():
                warnings.simplefilter("error", UserWarning)
                get_redis_connection(url=redis_url())
        finally:
            run_sync(lifecycle.shutdown)

    def test_registry_pools_do_not_warn(self):
        lifecycle = RedisLifecycle(
            pools={"d": PoolConfig(url=redis_url())}, strict=True
        )
        run_sync(lifecycle.startup)
        try:
            with warnings.catch_warnings():
                warnings.simplefilter("error", UserWarning)
                lifecycle.client("d")
        finally:
            run_sync(lifecycle.shutdown)


class TestLifecycleIntegration:
    pytestmark = pytest.mark.asyncio

    async def test_context_manager_closes_owned_pool(self):
        lifecycle = RedisLifecycle(pools={"d": PoolConfig(url=redis_url())})
        async with lifecycle:
            client = lifecycle.client("d")
            await client.ping()
            assert _pool_has_connections(client)
        assert not _pool_has_connections(client)
        assert get_active() is None

    async def test_borrowed_client_survives_shutdown(self):
        external = get_redis_connection(url=redis_url())
        lifecycle = RedisLifecycle(pools={})
        lifecycle.register("ext", external)
        async with lifecycle:
            await external.ping()
            assert _pool_has_connections(external)
        assert _pool_has_connections(external), "shutdown closed a borrowed client"
        await external.ping()
        await aclose_client(external)

    async def test_model_round_trip_via_bind(self):
        lifecycle = RedisLifecycle(pools={"d": PoolConfig(url=redis_url())})
        model = _model(lifecycle.bind("d"), "BindModel")
        async with lifecycle:
            obj = await model(name="a").save()
            assert (await model.get(obj.pk)).name == "a"

    async def test_model_round_trip_via_string_alias(self):
        lifecycle = RedisLifecycle(pools={"d": PoolConfig(url=redis_url())})
        model = _model("d", "StringAliasModel")
        async with lifecycle:
            obj = await model(name="b").save()
            assert (await model.get(obj.pk)).name == "b"

    async def test_client_name_is_stamped(self):
        lifecycle = RedisLifecycle(
            app_name="svc", pools={"d": PoolConfig(url=redis_url())}
        )
        async with lifecycle:
            info = await lifecycle.client("d").execute_command("CLIENT", "INFO")
        assert "name=svc:d" in info.replace("\r", "")

    async def test_use_after_shutdown_raises(self):
        lifecycle = RedisLifecycle(pools={"d": PoolConfig(url=redis_url())})
        async with lifecycle:
            pass
        from aredis_om.model.model import RedisModelError

        with pytest.raises(RedisModelError, match="shut down"):
            lifecycle.client("d")

    async def test_shutdown_is_idempotent(self):
        lifecycle = RedisLifecycle(pools={"d": PoolConfig(url=redis_url())})
        await lifecycle.startup()
        await lifecycle.client("d").ping()
        await lifecycle.shutdown()
        await lifecycle.shutdown()

    async def test_ping_on_startup_rejects_dead_server(self):
        lifecycle = RedisLifecycle(
            ping_on_startup=True, pools={"d": PoolConfig(url="redis://127.0.0.1:59999")}
        )
        with pytest.raises(Exception):
            await lifecycle.startup()
        await lifecycle.shutdown()


class TestObservabilityHook:
    def test_otel_enable_and_disable_are_owned(self):
        lifecycle = RedisLifecycle(pools={}, otel=True)
        with mock.patch("aredis_om.observability.enable_observability") as enable:
            with mock.patch("aredis_om.observability.disable_observability") as disable:
                with mock.patch(
                    "aredis_om.lifecycle._otel_is_enabled", return_value=False
                ):
                    run_sync(lifecycle.startup)
                    run_sync(lifecycle.shutdown)
        enable.assert_called_once()
        disable.assert_called_once()

    def test_otel_left_alone_when_app_enabled_it(self):
        lifecycle = RedisLifecycle(pools={}, otel=True)
        with mock.patch("aredis_om.observability.enable_observability"):
            with mock.patch("aredis_om.observability.disable_observability") as disable:
                with mock.patch(
                    "aredis_om.lifecycle._otel_is_enabled", return_value=True
                ):
                    run_sync(lifecycle.startup)
                    run_sync(lifecycle.shutdown)
        disable.assert_not_called()


class TestMigrationsHook:
    def test_migrations_off_by_default(self):
        lifecycle = RedisLifecycle(pools={})
        with mock.patch("aredis_om.model.migrations.migrator.Migrator") as migrator:
            run_sync(lifecycle.startup)
            run_sync(lifecycle.shutdown)
        migrator.assert_not_called()

    def test_migrations_run_when_opted_in(self):
        lifecycle = RedisLifecycle(pools={}, run_migrations=True)
        with mock.patch("aredis_om.model.migrations.migrator.Migrator") as migrator:
            migrator.return_value.run = mock.AsyncMock()
            run_sync(lifecycle.startup)
            run_sync(lifecycle.shutdown)
        migrator.return_value.run.assert_called_once()
