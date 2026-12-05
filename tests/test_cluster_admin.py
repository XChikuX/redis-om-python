# type: ignore
"""ClusterAdmin against a real 6-node cluster (Redis 8.2+/8.4+).

Every test here asserts on replies from live nodes, so a skip means the
cluster on ports 7001-7006 is down. See ``make redis_cluster``.
"""

import asyncio
import time

import pytest
import pytest_asyncio
import redis as sync_redis
import redis.asyncio as aioredis
from redis.exceptions import ResponseError

from aredis_om import (
    ClusterAdmin,
    get_redis_connection,
    has_migration,
    has_slot_stats,
    is_cluster_mode,
)

from ._sync_redis import cluster_required
from .conftest import py_test_mark_asyncio

pytestmark = pytest.mark.xdist_group(name="cluster")

CLUSTER_PORT = 7001
STANDALONE_URL = "redis://localhost:6380?decode_responses=True"


def cluster_available():
    """Check if cluster is accessible."""
    try:
        rc = sync_redis.RedisCluster(
            host="localhost", port=CLUSTER_PORT, decode_responses=True
        )
        rc.ping()
        rc.close()
        return True
    except Exception:
        return False


if not cluster_available():
    if cluster_required():
        pytest.exit(
            "Redis cluster not available on port 7001 but "
            "REDIS_OM_CLUSTER_REQUIRED is set",
            returncode=1,
        )

requires_cluster = pytest.mark.skipif(
    not cluster_available(), reason="Redis cluster not available on port 7001"
)


@pytest_asyncio.fixture
async def cluster_conn():
    conn = aioredis.RedisCluster(
        host="localhost", port=CLUSTER_PORT, decode_responses=True
    )
    if hasattr(conn, "initialize"):
        await conn.initialize()
    yield conn
    await conn.aclose()


@pytest_asyncio.fixture
async def standalone_conn():
    conn = get_redis_connection(url=STANDALONE_URL)
    yield conn
    await conn.aclose()


@pytest_asyncio.fixture
def admin(cluster_conn):
    return ClusterAdmin(cluster_conn)


@pytest_asyncio.fixture
def standalone_admin(standalone_conn):
    return ClusterAdmin(standalone_conn)


# ── Capability probes ─────────────────────────────────────────────────


@requires_cluster
class TestProbesOnCluster:
    @py_test_mark_asyncio
    async def test_is_cluster_mode_true(self, admin):
        assert await admin.is_cluster_mode() is True

    @py_test_mark_asyncio
    async def test_has_slot_stats_true(self, admin):
        assert await admin.has_slot_stats() is True

    @py_test_mark_asyncio
    async def test_has_migration_true(self, admin):
        assert await admin.has_migration() is True

    @py_test_mark_asyncio
    async def test_module_level_probes(self, cluster_conn):
        assert await is_cluster_mode(cluster_conn) is True
        assert await has_slot_stats(cluster_conn) is True
        assert await has_migration(cluster_conn) is True


class TestProbesOnStandalone:
    @py_test_mark_asyncio
    async def test_is_cluster_mode_false(self, standalone_admin):
        assert await standalone_admin.is_cluster_mode() is False

    @py_test_mark_asyncio
    async def test_has_slot_stats_false(self, standalone_admin):
        assert await standalone_admin.has_slot_stats() is False

    @py_test_mark_asyncio
    async def test_has_migration_false(self, standalone_admin):
        assert await standalone_admin.has_migration() is False

    @py_test_mark_asyncio
    async def test_slot_stats_raises_on_standalone(self, standalone_admin):
        with pytest.raises(ResponseError, match="cluster support disabled"):
            await standalone_admin.slot_stats(slot_range=(0, 0))

    @py_test_mark_asyncio
    async def test_migration_status_raises_on_standalone(self, standalone_admin):
        with pytest.raises(ResponseError, match="cluster support disabled"):
            await standalone_admin.migration_status(all=True)


# ── CLUSTER SLOT-STATS ────────────────────────────────────────────────


@requires_cluster
class TestSlotStats:
    @py_test_mark_asyncio
    async def test_slotsrange_returns_one_row_per_slot(self, admin):
        rows = await admin.slot_stats(slot_range=(10, 19))
        assert [r["slot"] for r in rows] == list(range(10, 20))
        assert all(r["node"] for r in rows)
        assert all(r["key-count"] >= 0 for r in rows)

    @py_test_mark_asyncio
    async def test_slotsrange_spans_all_primaries(self, admin):
        rows = await admin.slot_stats(slot_range=(0, 16383))
        assert len(rows) == 16384
        assert len({r["node"] for r in rows}) == 3

    @py_test_mark_asyncio
    async def test_slotsrange_counts_keys_in_slot(self, admin, cluster_conn):
        await cluster_conn.set("{csa-slotstats}:k", "v")
        try:
            slot = cluster_conn.keyslot("{csa-slotstats}:k")
            rows = await admin.slot_stats(slot_range=(slot, slot))
            assert len(rows) == 1
            assert rows[0]["key-count"] >= 1
        finally:
            await cluster_conn.delete("{csa-slotstats}:k")

    @py_test_mark_asyncio
    async def test_orderby_desc_is_sorted(self, admin):
        rows = await admin.slot_stats(order_by="key-count", desc=True)
        counts = [r["key-count"] for r in rows]
        assert counts == sorted(counts, reverse=True)

    @py_test_mark_asyncio
    async def test_orderby_asc_is_sorted(self, admin):
        rows = await admin.slot_stats(order_by="key-count")
        counts = [r["key-count"] for r in rows]
        assert counts == sorted(counts)

    @py_test_mark_asyncio
    async def test_orderby_limit_is_applied_after_merge(self, admin):
        rows = await admin.slot_stats(order_by="key-count", limit=2)
        assert len(rows) == 2

    @py_test_mark_asyncio
    async def test_orderby_finds_seeded_keys(self, admin, cluster_conn):
        keys = [f"{{csa-order}}:{i}" for i in range(30)]
        try:
            await cluster_conn.mset_nonatomic({k: "x" for k in keys})
            slot = cluster_conn.keyslot(keys[0])
            rows = await admin.slot_stats(order_by="key-count", desc=True)
            top = next(r for r in rows if r["slot"] == slot)
            assert top["key-count"] >= len(keys)
        finally:
            await cluster_conn.delete(*keys)

    @py_test_mark_asyncio
    async def test_orderby_rejects_metric_disabled_at_startup(self, admin):
        with pytest.raises(ResponseError, match="Unrecognized sort metric"):
            await admin.slot_stats(order_by="cpu-usec")

    @py_test_mark_asyncio
    async def test_rejects_both_orderby_and_range(self, admin):
        with pytest.raises(ValueError, match="mutually exclusive"):
            await admin.slot_stats(order_by="key-count", slot_range=(0, 1))

    @py_test_mark_asyncio
    async def test_rejects_no_filter(self, admin):
        with pytest.raises(ValueError, match="needs order_by or slot_range"):
            await admin.slot_stats()


# ── CLUSTER MIGRATION ─────────────────────────────────────────────────


@requires_cluster
class TestMigration:
    @py_test_mark_asyncio
    async def test_status_all_is_a_list(self, admin):
        assert isinstance(await admin.migration_status(all=True), list)

    @py_test_mark_asyncio
    async def test_status_unknown_id_is_empty(self, admin):
        assert await admin.migration_status(task_id="0" * 40) == []

    @py_test_mark_asyncio
    async def test_cancel_unknown_id_returns_zero(self, admin):
        assert await admin.migration_cancel(task_id="0" * 40) == 0

    @py_test_mark_asyncio
    async def test_status_rejects_task_id_and_all(self, admin):
        with pytest.raises(ValueError, match="not both"):
            await admin.migration_status("x", all=True)
        with pytest.raises(ValueError, match="not both"):
            await admin.migration_cancel("x", all=True)

    @py_test_mark_asyncio
    async def test_import_rejects_odd_slot_ranges(self, admin):
        with pytest.raises(ValueError, match="pairs"):
            await admin.migration_import(0, 1, 2)

    @py_test_mark_asyncio
    async def test_import_moves_slot_and_key_survives(self, admin, cluster_conn):
        key = "{csa-migration}:k"
        await cluster_conn.set(key, "v")
        slot = cluster_conn.keyslot(key)
        task_id = await admin.migration_import(slot, slot)
        try:
            assert isinstance(task_id, str) and task_id
            await _await_state(admin, task_id, "completed")
            assert await cluster_conn.get(key) == "v"
            task = next(
                t
                for t in await admin.migration_status(task_id=task_id)
                if t["id"] == task_id
            )
            assert task["slots"] == f"{slot}-{slot}"
            assert task["state"] == "completed"
        finally:
            await cluster_conn.delete(key)

    @py_test_mark_asyncio
    async def test_import_on_owner_is_rejected(self, admin, cluster_conn):
        slot = cluster_conn.keyslot("{csa-owner}:k")
        owner = cluster_conn.get_node_from_key("{csa-owner}:k")
        with pytest.raises(ResponseError, match="already the owner"):
            await admin.migration_import(slot, slot, node=owner)


async def _await_state(admin, task_id, state, timeout=30.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        tasks = await admin.migration_status(task_id=task_id)
        if tasks and tasks[0]["state"] == state:
            return tasks[0]
        await asyncio.sleep(0.1)
    raise AssertionError(f"migration {task_id} never reached {state!r}")
