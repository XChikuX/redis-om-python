# type: ignore
"""Tests for HOTKEYS observability (Redis 8.6+).

HOTKEYS is a server-side top-K hot-key sampler. These tests skip
gracefully on servers without the full START/GET/STOP/RESET cycle,
which includes Valkey (it ships only GET/HELP/RESET).
"""

import asyncio

import pytest
import pytest_asyncio

from aredis_om import get_redis_connection
from aredis_om.hotkeys import (
    HotKeysSnapshot,
    _command_names,
    has_hotkeys,
    hotkeys_get,
    hotkeys_reset,
    hotkeys_snapshot,
    hotkeys_start,
    hotkeys_stop,
)

from .conftest import py_test_mark_asyncio


# HOTKEYS sampling is a server-wide singleton session: only one
# ``HOTKEYS START`` can be active on a given Redis at a time. Under
# pytest-xdist's parallel workers, tests in this module would race and
# the second ``START`` would raise ``hotkey tracking session already in
# progress``. Group all hotkeys tests on one worker to serialize them.
pytestmark = pytest.mark.xdist_group(name="hotkeys")


@pytest.fixture
def db():
    return get_redis_connection()


@pytest_asyncio.fixture
async def hotkeys_db(db):
    if not await has_hotkeys(db):
        pytest.skip("requires the HOTKEYS START/GET/STOP/RESET cycle")
    return db


class TestCapability:
    @py_test_mark_asyncio
    async def test_has_hotkeys(self, hotkeys_db):
        assert await has_hotkeys(hotkeys_db) is True


class TestCommandNames:
    def test_resp3_dict_includes_nested_subcommands(self):
        info = {
            "hotkeys": {
                "name": "hotkeys",
                "subcommands": [["hotkeys|get", 2], ["hotkeys|reset", 2]],
            }
        }
        assert _command_names(info) == {"hotkeys", "get", "reset"}

    def test_resp2_list_includes_sibling_subcommands(self):
        info = [["hotkeys", -2], ["hotkeys|start", -2], None, ["hotkeys|stop", 2]]
        assert _command_names(info) == {"hotkeys", "start", "stop"}

    def test_partial_cycle_is_detected(self):
        valkey_info = {
            "hotkeys": {
                "subcommands": [
                    ["hotkeys|get", 2],
                    ["hotkeys|help", 2],
                    ["hotkeys|reset", 2],
                ]
            }
        }
        assert {"start", "get", "stop", "reset"} - _command_names(valkey_info) == {
            "start",
            "stop",
        }


class TestStartStop:
    @py_test_mark_asyncio
    async def test_start_with_duration(self, hotkeys_db):
        await hotkeys_start(hotkeys_db, metrics=["CPU"], duration_seconds=1)
        await asyncio.sleep(2)
        snap = await hotkeys_get(hotkeys_db)
        assert isinstance(snap, HotKeysSnapshot)
        await hotkeys_reset(hotkeys_db)

    @py_test_mark_asyncio
    async def test_start_invalid_metric_raises(self, db):
        with pytest.raises(ValueError, match="CPU.*NET"):
            await hotkeys_start(db, metrics=["INVALID"], duration_seconds=1)

    @py_test_mark_asyncio
    async def test_start_empty_metrics_raises(self, db):
        with pytest.raises(ValueError, match="at least one metric"):
            await hotkeys_start(db, metrics=[], duration_seconds=1)

    @py_test_mark_asyncio
    async def test_stop_and_reset(self, hotkeys_db):
        await hotkeys_start(hotkeys_db, metrics=["CPU"], duration_seconds=1)
        await asyncio.sleep(2)  # let it auto-stop
        assert await hotkeys_stop(hotkeys_db) is True
        assert await hotkeys_reset(hotkeys_db) is True


class TestGet:
    @py_test_mark_asyncio
    async def test_get_after_collection(self, hotkeys_db):
        await hotkeys_start(
            hotkeys_db, metrics=["CPU", "NET"], top_k=5, duration_seconds=1
        )
        for i in range(10):
            await hotkeys_db.set(f"hotkeys:test:{i}", "x" * 100)
        await hotkeys_db.get("hotkeys:test:0")

        await asyncio.sleep(2)
        snap = await hotkeys_get(hotkeys_db)
        await hotkeys_reset(hotkeys_db)

        assert isinstance(snap, HotKeysSnapshot)
        assert snap.sample_ratio == 1
        assert snap.duration_ms > 0
        assert isinstance(snap.top_by_cpu, list)
        assert isinstance(snap.top_by_net, list)

    @py_test_mark_asyncio
    async def test_snapshot_fields_populated(self, hotkeys_db):
        await hotkeys_start(hotkeys_db, metrics=["CPU"], duration_seconds=1)
        await asyncio.sleep(2)
        snap = await hotkeys_get(hotkeys_db)
        await hotkeys_reset(hotkeys_db)

        assert isinstance(snap.top_by_cpu, list)
        assert snap.top_by_net == []

    @py_test_mark_asyncio
    async def test_raw_dict_contains_metadata(self, hotkeys_db):
        await hotkeys_start(hotkeys_db, metrics=["CPU"], duration_seconds=1)
        await asyncio.sleep(2)
        snap = await hotkeys_get(hotkeys_db)
        await hotkeys_reset(hotkeys_db)

        assert "sample-ratio" in snap.raw
        assert "collection-duration-ms" in snap.raw


class TestSnapshotHelper:
    @py_test_mark_asyncio
    async def test_snapshot_helper_runs_cycle(self, hotkeys_db):
        async def gen_load():
            for _ in range(20):
                try:
                    await hotkeys_db.set("hotkeys:helper:key", "x" * 200)
                except Exception:
                    pass
                await asyncio.sleep(0.05)

        task = asyncio.create_task(gen_load())
        snap = await hotkeys_snapshot(
            hotkeys_db, metrics=["CPU", "NET"], duration_seconds=1
        )
        await task

        assert isinstance(snap, HotKeysSnapshot)
        assert snap.duration_ms > 0

    @py_test_mark_asyncio
    async def test_snapshot_helper_rejects_zero_duration(self, db):
        with pytest.raises(ValueError, match="duration_seconds"):
            await hotkeys_snapshot(db, duration_seconds=0)


class TestTopKBounded:
    @py_test_mark_asyncio
    async def test_topk_count_limit(self, hotkeys_db):
        await hotkeys_start(hotkeys_db, metrics=["CPU"], top_k=2, duration_seconds=1)
        await asyncio.sleep(2)
        snap = await hotkeys_get(hotkeys_db)
        await hotkeys_reset(hotkeys_db)

        assert len(snap.top_by_cpu) <= 2
