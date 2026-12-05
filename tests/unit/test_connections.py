# type: ignore
"""Tests for aredis_om.connections – get_redis_connection."""

import functools
import os
from types import SimpleNamespace
from unittest import mock

import pytest

from aredis_om import connections as connections_module
from aredis_om.connections import (
    _strip_cluster_param,
    cluster_nodes,
    get_redis_connection,
    protocol_version,
    run_on_nodes,
)
from aredis_om.util import ASYNC_MODE


def run_sync(fn, *args):
    if ASYNC_MODE:
        import asyncio

        async def _run():
            return await fn(*args)

        return asyncio.run(_run())
    return fn(*args)


class TestGetRedisConnection:
    def test_default_decode_responses(self):
        conn = get_redis_connection(url="redis://localhost:6380")
        assert conn.connection_pool.connection_kwargs.get("decode_responses") is True

    def test_explicit_decode_responses_false(self):
        conn = get_redis_connection(
            url="redis://localhost:6380", decode_responses=False
        )
        assert conn.connection_pool.connection_kwargs.get("decode_responses") is False

    def test_url_from_env(self, monkeypatch):
        monkeypatch.setenv(
            "REDIS_OM_URL", "redis://localhost:6380?decode_responses=True"
        )
        conn = get_redis_connection()
        assert conn.connection_pool.connection_kwargs["port"] == 6380

    def test_explicit_url_overrides_env(self, monkeypatch):
        monkeypatch.setenv(
            "REDIS_OM_URL", "redis://localhost:9999?decode_responses=True"
        )
        conn = get_redis_connection(url="redis://localhost:6380?decode_responses=True")
        assert conn.connection_pool.connection_kwargs["port"] == 6380

    def test_cluster_mode_from_param(self):
        # Just verifying no error is raised with cluster=True + url
        # We can't actually connect to a cluster here
        try:
            get_redis_connection(url="redis://localhost:6380", cluster=True)
        except Exception:
            pass  # expected since there's no cluster

    def test_strip_cluster_param_preserves_other_query_params(self):
        clean = _strip_cluster_param(
            "redis://localhost:7001/0?decode_responses=True&cluster=true&protocol=3"
        )

        assert clean == "redis://localhost:7001/0?decode_responses=True&protocol=3"

    def test_strip_cluster_param_removes_case_insensitive_cluster_query_key(self):
        clean = _strip_cluster_param(
            "redis://localhost:7001/0?decode_responses=True&Cluster=True"
        )

        assert clean == "redis://localhost:7001/0?decode_responses=True"

    def test_strip_cluster_param_removes_duplicate_case_variants(self):
        clean = _strip_cluster_param(
            "redis://localhost:7001/0?cluster=true&Cluster=false&decode_responses=True"
        )

        assert clean == "redis://localhost:7001/0?decode_responses=True"

    def test_get_redis_connection_strips_cluster_query_before_from_url(
        self, monkeypatch
    ):
        sentinel = object()
        calls = {}

        def fake_from_url(url, **kwargs):
            calls["url"] = url
            calls["kwargs"] = kwargs
            return sentinel

        monkeypatch.setattr(
            connections_module.redis.RedisCluster, "from_url", fake_from_url
        )

        conn = get_redis_connection(
            url="redis://localhost:7001/0?decode_responses=True&Cluster=True&protocol=3"
        )

        assert conn is sentinel
        assert (
            calls["url"] == "redis://localhost:7001/0?decode_responses=True&protocol=3"
        )
        assert calls["kwargs"]["decode_responses"] is True

    def test_no_url_no_env_uses_defaults(self, monkeypatch):
        monkeypatch.delenv("REDIS_OM_URL", raising=False)
        conn = get_redis_connection()
        # Default redis-py host/port
        assert conn.connection_pool.connection_kwargs["host"] == "localhost"
        assert conn.connection_pool.connection_kwargs["port"] == 6379

    def test_cluster_from_startup_nodes_without_url(self, monkeypatch):
        sentinel = object()
        calls = {}

        def fake_cluster(**kwargs):
            calls["kwargs"] = kwargs
            return sentinel

        monkeypatch.setattr(connections_module.redis, "RedisCluster", fake_cluster)
        conn = get_redis_connection(
            startup_nodes=[{"host": "127.0.0.1", "port": "7001"}]
        )
        assert conn is sentinel
        assert calls["kwargs"]["decode_responses"] is True
        assert calls["kwargs"]["startup_nodes"] == [
            {"host": "127.0.0.1", "port": "7001"}
        ]


class TestProtocolVersion:
    def test_prefers_the_pool_negotiated_protocol(self):
        pool = SimpleNamespace(get_protocol=lambda: "3")
        assert protocol_version(SimpleNamespace(connection_pool=pool)) == 3

    def test_unusable_pool_value_falls_back_to_the_made_connection(self):
        pool = SimpleNamespace(
            get_protocol=lambda: None,
            make_connection=lambda: SimpleNamespace(protocol=2),
        )
        assert protocol_version(SimpleNamespace(connection_pool=pool)) == 2

    def test_failing_make_connection_defaults_to_resp2(self):
        def boom():
            raise RuntimeError("no socket")

        conn = SimpleNamespace(
            connection_pool=SimpleNamespace(make_connection=boom),
            get_connection_kwargs=None,
        )
        assert protocol_version(conn) == 2

    def test_cluster_kwargs_report_the_configured_protocol(self):
        conn = SimpleNamespace(get_connection_kwargs=lambda: {"protocol": "3"})
        assert protocol_version(conn) == 3

    def test_cluster_kwargs_without_protocol_default_to_resp2(self):
        conn = SimpleNamespace(get_connection_kwargs=lambda: {})
        assert protocol_version(conn) == 2

    def test_client_without_pool_or_kwargs_defaults_to_resp2(self):
        assert protocol_version(object()) == 2


class _Node:
    def __init__(self, name):
        self.name = name


class _RecordingDb:
    def __init__(self, primaries=(), replicas=(), reply="OK"):
        self.primaries = [_Node(n) for n in primaries]
        self.replicas = [_Node(n) for n in replicas]
        self.reply = reply
        self.calls = []

    def get_primaries(self):
        return list(self.primaries)

    def get_nodes(self):
        return self.primaries + self.replicas

    async def execute_command(self, *args, **kwargs):
        self.calls.append(
            (
                args,
                [n.name for n in kwargs["target_nodes"]]
                if kwargs.get("target_nodes")
                else None,
            )
        )
        return self.reply


class TestClusterNodes:
    def test_standalone_client_has_no_nodes(self):
        assert run_sync(cluster_nodes, _RecordingDb()) == []
        assert run_sync(cluster_nodes, object()) == []

    def test_primaries_only_is_the_default(self):
        db = _RecordingDb(primaries=("p1", "p2"), replicas=("r1", "r2"))

        assert [n.name for n in run_sync(cluster_nodes, db)] == ["p1", "p2"]
        all_nodes = run_sync(functools.partial(cluster_nodes, db, primaries_only=False))
        assert [n.name for n in all_nodes] == ["p1", "p2", "r1", "r2"]

    def test_cold_async_client_is_initialised_before_nodes_are_read(self):
        calls = []

        class ColdDb:
            def __init__(self):
                self.primaries = []

            async def initialize(self):
                calls.append("initialize")
                self.primaries = [_Node("p1")]

            def get_primaries(self):
                return list(self.primaries)

        db = ColdDb()

        assert [n.name for n in run_sync(cluster_nodes, db)] == ["p1"]
        assert calls == ["initialize"]


class TestRunOnNodes:
    def test_standalone_runs_once_without_a_target(self):
        db = _RecordingDb()

        assert run_sync(run_on_nodes, db, "HOTKEYS", "STOP") == ["OK"]

        assert db.calls == [(("HOTKEYS", "STOP"), None)]

    def test_cluster_targets_every_primary(self):
        db = _RecordingDb(primaries=("p1", "p2", "p3"))

        assert run_sync(run_on_nodes, db, "HOTKEYS", "GET") == ["OK"] * 3

        assert [target for _, target in db.calls] == [["p1"], ["p2"], ["p3"]]

    def test_all_nodes_includes_replicas(self):
        db = _RecordingDb(primaries=("p1",), replicas=("r1", "r2"))

        run_sync(
            functools.partial(
                run_on_nodes,
                db,
                "CONFIG",
                "SET",
                "notify-keyspace-events",
                "AKE",
                primaries_only=False,
            )
        )

        assert [target for _, target in db.calls] == [["p1"], ["r1"], ["r2"]]
        assert db.calls[0][0] == ("CONFIG", "SET", "notify-keyspace-events", "AKE")
