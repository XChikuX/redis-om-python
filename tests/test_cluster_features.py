# type: ignore
"""Live cluster tests for features that route differently on Redis Cluster.

Cursors are node-local, ``HOTKEYS`` and ``notify-keyspace-events`` are
per-node state, and keyless commands have no slot to route by. These tests
need the 6-node cluster on ports 7001-7006 (``make redis_cluster``).
"""

import asyncio

import pytest
import redis as sync_redis
import redis.asyncio as aioredis
from redis.crc import key_slot

from aredis_om import FindQueryCursor, HashModel, JsonModel, Field, Migrator
from aredis_om.hotkeys import (
    _parse_snapshot,
    has_hotkeys,
    hotkeys_get,
    hotkeys_start,
)
from aredis_om.connections import cluster_nodes
from aredis_om.model.keyspace_events import (
    disable_keyspace_events,
    enable_keyspace_events,
)
from aredis_om.model.search_admin import has_ft_aliaslist, list_index_aliases
from aredis_om.model.sorted_set import SortedSetOps

from ._sync_redis import cluster_required
from .conftest import py_test_mark_asyncio

CLUSTER_PORT = 7001
BUS_WARNING = "cluster-bus-port-protected-mode"


def cluster_available() -> bool:
    try:
        rc = sync_redis.RedisCluster(
            host="localhost", port=CLUSTER_PORT, decode_responses=True
        )
        rc.ping()
        rc.close()
        return True
    except Exception:
        return False


pytestmark = [
    pytest.mark.xdist_group(name="cluster"),
    pytest.mark.filterwarnings(f"ignore:.*{BUS_WARNING}.*:UserWarning"),
]

if not cluster_available():
    if cluster_required():
        pytest.exit(
            "Redis cluster not available on port 7001 but "
            "REDIS_OM_CLUSTER_REQUIRED is set",
            returncode=1,
        )
    pytestmark.append(
        pytest.mark.skip(reason="Redis cluster not available on port 7001")
    )


def _primary_kwargs(conn) -> dict:
    return {"target_nodes": [conn.get_default_node()]}


async def _drop_index(conn, name: str) -> None:
    try:
        await conn.execute_command("FT.DROPINDEX", name, "DD", **_primary_kwargs(conn))
    except Exception:
        pass


async def _index_on_non_default_node(conn, stem: str) -> str:
    # The async cluster client learns the topology on its first command.
    await conn.ping()
    default = conn.get_default_node().name
    for i in range(5000):
        name = f"{stem}{i}"
        node = conn.nodes_manager.get_node_from_slot(key_slot(name.encode()))
        if node is not None and node.name != default:
            return name
    raise AssertionError("no index name hashes to a non-default primary")


# ── Cursors ─────────────────────────────────────────────────────────────


class TestClusterCursors:
    @py_test_mark_asyncio
    async def test_cursor_pages_every_row_on_a_non_default_node_index(self):
        conn = aioredis.RedisCluster(
            host="localhost", port=CLUSTER_PORT, decode_responses=True
        )
        index = await _index_on_non_default_node(conn, "cluster_cursor_far")
        try:

            class Doc(HashModel, index=True):
                name: str = Field(index=True)

                class Meta:
                    global_key_prefix = "cluster-cursor-far"
                    index_name = index
                    database = conn

            await Migrator().run()
            await Doc.add([Doc(name=f"n{i}") for i in range(25)])
            await asyncio.sleep(0.5)

            cursor = await Doc.find().iter_cursor(count=10)
            assert cursor.node == conn.get_default_node().name
            assert cursor.total == 25

            # read() first drains the page fetched by iter_cursor(), then
            # pulls the remaining pages from the node that owns the cursor.
            assert [len(await cursor.read()) for _ in range(3)] == [10, 10, 5]
            assert cursor.exhausted
            assert cursor.total == 25
            assert await cursor.read() == []
        finally:
            await _drop_index(conn, index)
            await conn.aclose()

    @py_test_mark_asyncio
    async def test_async_iteration_and_all(self):
        conn = aioredis.RedisCluster(
            host="localhost", port=CLUSTER_PORT, decode_responses=True
        )
        try:

            class Doc(HashModel, index=True):
                name: str = Field(index=True)

                class Meta:
                    global_key_prefix = "cluster-cursor-iter"
                    index_name = "cluster_cursor_iter"
                    database = conn

            await Migrator().run()
            await Doc.add([Doc(name=f"n{i}") for i in range(35)])
            await asyncio.sleep(0.5)

            rows = [m async for m in await Doc.find().iter_cursor(count=10)]
            assert sorted(r.name for r in rows) == sorted(f"n{i}" for i in range(35))

            cursor = await Doc.find().iter_cursor(count=10, max_idle=60_000)
            assert len(await cursor.all()) == 35
        finally:
            await _drop_index(conn, "cluster_cursor_iter")
            await conn.aclose()

    @py_test_mark_asyncio
    async def test_token_restores_on_a_client_that_never_ran_the_aggregate(self):
        conn = aioredis.RedisCluster(
            host="localhost", port=CLUSTER_PORT, decode_responses=True
        )
        other = aioredis.RedisCluster(
            host="localhost", port=CLUSTER_PORT, decode_responses=True
        )
        try:

            class Doc(HashModel, index=True):
                name: str = Field(index=True)

                class Meta:
                    global_key_prefix = "cluster-cursor-token"
                    index_name = "cluster_cursor_token"
                    database = conn

            await Migrator().run()
            await Doc.add([Doc(name=f"n{i}") for i in range(25)])
            await asyncio.sleep(0.5)

            token = (await Doc.find().iter_cursor(count=10)).token(secret="s3cret")
            Doc.Meta.database = other
            Doc._meta.database = other

            restored = FindQueryCursor.from_token(Doc, token, secret="s3cret")
            assert restored.node == conn.get_default_node().name
            assert len(await restored.read()) == 10
            assert len(await restored.read()) == 5
            assert restored.exhausted
        finally:
            await _drop_index(conn, "cluster_cursor_token")
            await conn.aclose()
            await other.aclose()

    @py_test_mark_asyncio
    async def test_close_deletes_the_cursor_on_its_node(self):
        conn = aioredis.RedisCluster(
            host="localhost", port=CLUSTER_PORT, decode_responses=True
        )
        try:

            class Doc(HashModel, index=True):
                name: str = Field(index=True)

                class Meta:
                    global_key_prefix = "cluster-cursor-close"
                    index_name = "cluster_cursor_close"
                    database = conn

            await Migrator().run()
            await Doc.add([Doc(name=f"n{i}") for i in range(25)])
            await asyncio.sleep(0.5)

            cursor = await Doc.find().iter_cursor(count=10)
            cursor_id, node = cursor.cursor_id, cursor.node
            assert cursor_id != 0
            await cursor.close()
            assert cursor.cursor_id == 0

            with pytest.raises(Exception, match="Cursor not found"):
                await conn.execute_command(
                    "FT.CURSOR",
                    "READ",
                    "cluster_cursor_close",
                    cursor_id,
                    target_nodes=[conn.get_node(node_name=node)],
                )
        finally:
            await _drop_index(conn, "cluster_cursor_close")
            await conn.aclose()

    @py_test_mark_asyncio
    async def test_json_model_cursor_and_count(self):
        conn = aioredis.RedisCluster(
            host="localhost", port=CLUSTER_PORT, decode_responses=True
        )
        try:

            class Doc(JsonModel, index=True):
                name: str = Field(index=True)

                class Meta:
                    global_key_prefix = "cluster-cursor-json"
                    index_name = "cluster_cursor_json"
                    database = conn

            await Migrator().run()
            await Doc.add([Doc(name=f"n{i}") for i in range(12)])
            await asyncio.sleep(0.5)

            assert await Doc.find().count() == 12
            assert await Doc.find().aggregate_ct() == 12
            cursor = await Doc.find(Doc.name == "n3").iter_cursor(count=5)
            assert cursor.total == 1
            assert len(await cursor.all()) == 1
        finally:
            await _drop_index(conn, "cluster_cursor_json")
            await conn.aclose()


# ── Cluster pipelines ───────────────────────────────────────────────────


class TestClusterPipelineExpire:
    @py_test_mark_asyncio
    async def test_expire_queued_on_a_cluster_pipeline(self):
        conn = aioredis.RedisCluster(
            host="localhost", port=CLUSTER_PORT, decode_responses=True
        )
        try:

            class Doc(HashModel, index=True):
                name: str = Field(index=True)

                class Meta:
                    global_key_prefix = "cluster-expire"
                    index_name = "cluster_expire"
                    database = conn

            await Migrator().run()
            docs = [Doc(name=f"n{i}") for i in range(3)]
            await Doc.add(docs)

            pipe = conn.pipeline(transaction=False)
            for doc in docs:
                await doc.expire(120, pipeline=pipe)
            assert await pipe.execute() == [True, True, True]
            ttls = [await conn.ttl(doc.key()) for doc in docs]
            assert all(0 < ttl <= 120 for ttl in ttls)
        finally:
            await _drop_index(conn, "cluster_expire")
            await conn.aclose()


# ── Hot keys (per-shard sampling) ───────────────────────────────────────


async def _get_one_node(conn, node):
    return _parse_snapshot(
        await conn.execute_command("HOTKEYS", "GET", target_nodes=[node])
    )


async def _stop_hotkeys(conn) -> None:
    for node in await cluster_nodes(conn):
        for command in ("STOP", "RESET"):
            try:
                await conn.execute_command("HOTKEYS", command, target_nodes=[node])
            except Exception:
                pass


@pytest.mark.skipif(not cluster_available(), reason="Redis cluster not available")
class TestClusterHotkeys:
    @py_test_mark_asyncio
    async def test_snapshot_merges_every_shard(self):
        conn = aioredis.RedisCluster(
            host="localhost", port=CLUSTER_PORT, decode_responses=True
        )
        try:
            await _stop_hotkeys(conn)
            assert await has_hotkeys(conn)
            await hotkeys_start(conn, metrics=("NET",), top_k=5, duration_seconds=0)
            for i in range(150):
                await conn.set(f"cluster-hk:{i}", "x" * 64)
            snapshot = await hotkeys_get(conn)

            assert snapshot.tracking_active is True
            assert snapshot.total_net_bytes > 0
            assert len(snapshot.top_by_net) > 0
            assert all(key.startswith("cluster-hk:") for key, _ in snapshot.top_by_net)
        finally:
            await _stop_hotkeys(conn)
            for i in range(150):
                await conn.delete(f"cluster-hk:{i}")
            await conn.aclose()

    @py_test_mark_asyncio
    async def test_totals_equal_the_sum_of_the_shards(self):
        conn = aioredis.RedisCluster(
            host="localhost", port=CLUSTER_PORT, decode_responses=True
        )
        try:
            await _stop_hotkeys(conn)
            for i in range(150):
                await conn.set(f"cluster-hk-sum:{i}", "x" * 64)
            await hotkeys_start(conn, metrics=("NET",), top_k=3, duration_seconds=0)
            merged = await hotkeys_get(conn)
            per_shard = [
                await _get_one_node(conn, node) for node in await cluster_nodes(conn)
            ]

            assert merged.total_net_bytes == sum(s.total_net_bytes for s in per_shard)
        finally:
            await _stop_hotkeys(conn)
            for i in range(150):
                await conn.delete(f"cluster-hk-sum:{i}")
            await conn.aclose()


# ── Keyspace events (per-node config) ───────────────────────────────────


class TestClusterKeyspaceEvents:
    @py_test_mark_asyncio
    async def test_cold_client_reaches_every_node(self):
        # No command has run on this client yet: the topology is unknown and
        # must be initialised before fanning out.
        conn = aioredis.RedisCluster(
            host="localhost", port=CLUSTER_PORT, decode_responses=True
        )
        try:
            assert await enable_keyspace_events(conn, "AKE")
            assert len(conn.get_nodes()) == 6
            for node in conn.get_nodes():
                reply = await conn.execute_command(
                    "CONFIG", "GET", "notify-keyspace-events", target_nodes=[node]
                )
                assert reply["notify-keyspace-events"] == "AKE"
        finally:
            await disable_keyspace_events(conn)
            await conn.aclose()

    @py_test_mark_asyncio
    async def test_enable_and_disable_reach_every_node(self):
        conn = aioredis.RedisCluster(
            host="localhost", port=CLUSTER_PORT, decode_responses=True
        )
        try:
            assert await enable_keyspace_events(conn, "AKE")
            for node in conn.get_nodes():
                reply = await conn.execute_command(
                    "CONFIG", "GET", "notify-keyspace-events", target_nodes=[node]
                )
                assert reply["notify-keyspace-events"] == "AKE"

            assert await disable_keyspace_events(conn)
            for node in conn.get_nodes():
                reply = await conn.execute_command(
                    "CONFIG", "GET", "notify-keyspace-events", target_nodes=[node]
                )
                assert reply["notify-keyspace-events"] == ""
        finally:
            await disable_keyspace_events(conn)
            await conn.aclose()


# ── Same-slot multi-key commands ─────────────────────────────────────────


class TestClusterMultiKey:
    @py_test_mark_asyncio
    async def test_hash_tagged_keys_share_a_slot(self):
        conn = aioredis.RedisCluster(
            host="localhost", port=CLUSTER_PORT, decode_responses=True
        )
        try:
            ops = SortedSetOps(conn)
            await conn.zadd("{u1}:queue", {"a": 1, "b": 2})
            await conn.zadd("{u1}:done", {"a": 1})

            assert sorted(await ops.zunion_count("{u1}:queue", "{u1}:done")) == [
                "a",
                "b",
            ]
        finally:
            await conn.delete("{u1}:queue", "{u1}:done")
            await conn.aclose()

    @py_test_mark_asyncio
    async def test_cross_slot_keys_are_rejected(self):
        conn = aioredis.RedisCluster(
            host="localhost", port=CLUSTER_PORT, decode_responses=True
        )
        try:
            # redis-py rejects client-side once it knows the slots
            # (RedisClusterException) and the server rejects otherwise
            # (ClusterCrossSlotError); both are ResponseError-free contracts
            # that keep the command from touching data.
            with pytest.raises(
                (sync_redis.RedisClusterException, sync_redis.ResponseError)
            ):
                await SortedSetOps(conn).zunion_count("cluster-zs:a", "cluster-zs:b")
        finally:
            await conn.aclose()


# ── Search admin on a cluster ───────────────────────────────────────────


class TestClusterSearchAdmin:
    @py_test_mark_asyncio
    async def test_index_health_and_alias_list(self):
        conn = aioredis.RedisCluster(
            host="localhost", port=CLUSTER_PORT, decode_responses=True
        )
        try:

            class Doc(HashModel, index=True):
                name: str = Field(index=True)

                class Meta:
                    global_key_prefix = "cluster-admin"
                    index_name = "cluster_admin_idx"
                    database = conn

            await Migrator().run()

            health = await Doc.check_index_health()
            assert health["index_name"] == "cluster_admin_idx"
            assert health["indexing_failures"] == 0

            assert await has_ft_aliaslist(conn)
            assert await list_index_aliases(conn, "cluster_admin_idx") == []
        finally:
            await _drop_index(conn, "cluster_admin_idx")
            await conn.aclose()
