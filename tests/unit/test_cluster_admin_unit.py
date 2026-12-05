# type: ignore
"""Unit tests for ClusterAdmin — parsers, helpers, routing and argument building.

No Redis required: these exercise the pure-Python parsing, the node-routing
decisions (explicit ``target_nodes`` on a cluster client, plain
``execute_command`` on a standalone client) and argument assembly.

End-to-end coverage against real nodes lives in ``tests/test_cluster_admin.py``.
"""

import pytest

from aredis_om.model.cluster_admin import (
    ClusterAdmin,
    _num,
    _pairs_to_dict,
    _parse_migration_tasks,
    _parse_slot_stats,
    _str,
    has_migration,
    has_slot_stats,
    is_cluster_mode,
)


def py_test_mark_asyncio(f):
    return pytest.mark.asyncio(f)


# ── low-level helpers ─────────────────────────────────────────────────────


class TestStrHelper:
    def test_str_from_bytes(self):
        assert _str(b"hello") == "hello"

    def test_str_from_bytearray(self):
        assert _str(bytearray(b"world")) == "world"

    def test_str_passthrough(self):
        assert _str(42) == "42"

    def test_str_passes_through_str(self):
        assert _str("already") == "already"


class TestNumHelper:
    def test_num_from_bytes(self):
        assert _num(b"42") == 42

    def test_num_from_bytearray(self):
        assert _num(bytearray(b"7")) == 7

    def test_num_passthrough_int(self):
        assert _num(123) == 123

    def test_num_accepts_string(self):
        assert _num("99") == 99


# ── _pairs_to_dict ────────────────────────────────────────────────────────


class TestPairsToDict:
    def test_flat_pairs_to_dict(self):
        raw = [b"key-count", b"0", b"cpu-usec", b"1234"]
        assert _pairs_to_dict(raw) == {"key-count": b"0", "cpu-usec": b"1234"}

    def test_pairs_to_dict_with_str_keys(self):
        assert _pairs_to_dict(["a", 1, "b", 2]) == {"a": 1, "b": 2}

    def test_pairs_to_dict_none_returns_empty(self):
        assert _pairs_to_dict(None) == {}

    def test_pairs_to_dict_already_dict_returns_copy(self):
        original = {"x": 1, "y": 2}
        out = _pairs_to_dict(original)
        assert out == original
        assert out is not original

    def test_pairs_to_dict_empty_iterable(self):
        assert _pairs_to_dict([]) == {}

    def test_pairs_to_dict_odd_length_drops_last_key(self):
        assert _pairs_to_dict(["a", 1, "b"]) == {"a": 1}


# ── _parse_slot_stats ─────────────────────────────────────────────────────


class TestParseSlotStats:
    def test_none_returns_empty(self):
        assert _parse_slot_stats(None) == []

    def test_empty_list_returns_empty(self):
        assert _parse_slot_stats([]) == []

    def test_resp3_rows(self):
        raw = [[10, {"key-count": 0}], [11, {"key-count": 2}]]
        out = _parse_slot_stats(raw, "node:7001")
        assert out == [
            {"slot": 10, "node": "node:7001", "key-count": 0},
            {"slot": 11, "node": "node:7001", "key-count": 2},
        ]

    def test_resp2_rows(self):
        raw = [[b"10", [b"key-count", b"0"]]]
        assert _parse_slot_stats(raw) == [{"slot": 10, "node": None, "key-count": b"0"}]

    def test_all_metrics_preserved(self):
        stats = {
            "key-count": 1,
            "cpu-usec": 2,
            "memory-bytes": 3,
            "network-bytes-in": 4,
            "network-bytes-out": 5,
        }
        out = _parse_slot_stats([[7, stats]])
        assert out == [{"slot": 7, "node": None, **stats}]

    def test_dict_reply_becomes_single_row(self):
        assert _parse_slot_stats({10: {"key-count": 0}}) == [
            {"slot": 10, "node": None, "key-count": 0}
        ]

    def test_malformed_entries_are_skipped(self):
        raw = [[10, {"key-count": 0}], [11], "junk", [12, {"key-count": 1}, "x"]]
        out = _parse_slot_stats(raw)
        assert [r["slot"] for r in out] == [10]

    def test_unknown_shape_returns_empty(self):
        assert _parse_slot_stats("notalist") == []


# ── _parse_migration_tasks ────────────────────────────────────────────────


class TestParseMigrationTasks:
    def test_none_returns_empty(self):
        assert _parse_migration_tasks(None) == []

    def test_empty_list_returns_empty(self):
        assert _parse_migration_tasks([]) == []

    def test_list_of_dicts(self):
        raw = [{"id": "abc", "state": "completed"}, {"id": "def", "state": "failed"}]
        out = _parse_migration_tasks(raw)
        assert out == raw
        assert out[0] is not raw[0]

    def test_single_dict_is_wrapped(self):
        assert _parse_migration_tasks({"id": "abc"}) == [{"id": "abc"}]

    def test_resp2_flat_pairs(self):
        raw = [[b"id", b"abc", b"state", b"completed"]]
        assert _parse_migration_tasks(raw) == [{"id": b"abc", "state": b"completed"}]


# ── fake clients ──────────────────────────────────────────────────────────


class _FakeNode:
    def __init__(self, name):
        self.name = name


class _FakeStandalone:
    """Stand-in for a standalone redis client: no node API at all."""

    def __init__(self, *, side_effects=None, return_values=None):
        self.calls = []
        self._side_effects = list(side_effects or [])
        self._return_values = list(return_values or [])

    async def execute_command(self, *args, **kwargs):
        self.calls.append((args, kwargs))
        if self._side_effects:
            item = self._side_effects.pop(0)
            if isinstance(item, Exception):
                raise item
            return item
        if self._return_values:
            return self._return_values.pop(0)
        return None


class _FakeCluster(_FakeStandalone):
    """Stand-in for RedisCluster: node lookups plus node-targeted commands."""

    def __init__(
        self, *, primaries=None, replies=None, side_effects=None, return_values=None
    ):
        super().__init__(side_effects=side_effects, return_values=return_values)
        self._primaries = list(primaries or [])
        self._replies = dict(replies or {})
        self.initialized = 0

    async def initialize(self):
        self.initialized += 1

    def get_primaries(self):
        return self._primaries

    def get_default_node(self):
        return self._primaries[0] if self._primaries else None

    async def execute_command(self, *args, **kwargs):
        self.calls.append((args, kwargs))
        nodes = kwargs.get("target_nodes")
        assert nodes, "cluster commands must be sent to explicit nodes"
        key = (args, nodes[0].name)
        if key in self._replies:
            return self._replies[key]
        if self._side_effects:
            item = self._side_effects.pop(0)
            if isinstance(item, Exception):
                raise item
            return item
        return None


# ── routing ───────────────────────────────────────────────────────────────


class TestRouting:
    @py_test_mark_asyncio
    async def test_standalone_client_never_targets_nodes(self):
        db = _FakeStandalone(return_values=[[[0, {"key-count": 0}]]])
        rows = await ClusterAdmin(db).slot_stats(slot_range=(0, 0))
        assert rows == [{"slot": 0, "node": None, "key-count": 0}]
        assert db.calls[0][1] == {}

    @py_test_mark_asyncio
    async def test_cluster_client_initializes_before_node_lookup(self):
        node = _FakeNode("n1")
        db = _FakeCluster(
            primaries=[node],
            replies={(("CLUSTER", "SLOT-STATS", "SLOTSRANGE", 0, 0), "n1"): []},
        )
        await ClusterAdmin(db).slot_stats(slot_range=(0, 0))
        assert db.initialized >= 1

    @py_test_mark_asyncio
    async def test_slot_stats_fans_out_to_every_primary(self):
        n1, n2 = _FakeNode("n1"), _FakeNode("n2")
        db = _FakeCluster(
            primaries=[n1, n2],
            replies={
                (("CLUSTER", "SLOT-STATS", "SLOTSRANGE", 0, 1), "n1"): [
                    [0, {"key-count": 1}]
                ],
                (("CLUSTER", "SLOT-STATS", "SLOTSRANGE", 0, 1), "n2"): [
                    [1, {"key-count": 2}]
                ],
            },
        )
        rows = await ClusterAdmin(db).slot_stats(slot_range=(0, 1))
        assert {r["node"] for r in rows} == {"n1", "n2"}
        assert len(db.calls) == 2
        assert {call[1]["target_nodes"][0] for call in db.calls} == {n1, n2}

    @py_test_mark_asyncio
    async def test_migration_commands_use_the_default_node(self):
        node = _FakeNode("n1")
        db = _FakeCluster(primaries=[node], return_values=[[]])
        await ClusterAdmin(db).migration_status(all=True)
        args, kwargs = db.calls[-1]
        assert args == ("CLUSTER", "MIGRATION", "STATUS", "ALL")
        assert kwargs["target_nodes"] == [node]


# ── argument assembly ─────────────────────────────────────────────────────


class TestSlotStatsArgs:
    def _admin(self, reply=None):
        db = _FakeStandalone(return_values=[reply if reply is not None else []])
        return ClusterAdmin(db), db

    @py_test_mark_asyncio
    async def test_slot_range(self):
        admin, db = self._admin()
        await admin.slot_stats(slot_range=(10, 12))
        assert db.calls[0][0] == ("CLUSTER", "SLOT-STATS", "SLOTSRANGE", 10, 12)

    @py_test_mark_asyncio
    async def test_order_by_ascending(self):
        admin, db = self._admin()
        await admin.slot_stats(order_by="key-count")
        assert db.calls[0][0] == ("CLUSTER", "SLOT-STATS", "ORDERBY", "key-count")

    @py_test_mark_asyncio
    async def test_order_by_descending(self):
        admin, db = self._admin()
        await admin.slot_stats(order_by="key-count", desc=True)
        assert db.calls[0][0] == (
            "CLUSTER",
            "SLOT-STATS",
            "ORDERBY",
            "key-count",
            "DESC",
        )

    @py_test_mark_asyncio
    async def test_order_by_with_limit(self):
        admin, db = self._admin()
        await admin.slot_stats(order_by="key-count", limit=3, desc=True)
        assert db.calls[0][0] == (
            "CLUSTER",
            "SLOT-STATS",
            "ORDERBY",
            "key-count",
            "LIMIT",
            3,
            "DESC",
        )

    @py_test_mark_asyncio
    async def test_desc_ignored_without_order_by(self):
        admin, db = self._admin()
        await admin.slot_stats(slot_range=(0, 1), desc=True)
        assert "DESC" not in db.calls[0][0]

    @py_test_mark_asyncio
    async def test_rejects_order_by_with_slot_range(self):
        admin, _ = self._admin()
        with pytest.raises(ValueError, match="mutually exclusive"):
            await admin.slot_stats(order_by="key-count", slot_range=(0, 1))

    @py_test_mark_asyncio
    async def test_rejects_no_filter(self):
        admin, _ = self._admin()
        with pytest.raises(ValueError, match="needs order_by or slot_range"):
            await admin.slot_stats()


class TestSlotStatsMerging:
    @py_test_mark_asyncio
    async def test_order_by_sorts_merged_rows_across_nodes(self):
        n1, n2 = _FakeNode("n1"), _FakeNode("n2")
        db = _FakeCluster(
            primaries=[n1, n2],
            replies={
                (
                    (
                        "CLUSTER",
                        "SLOT-STATS",
                        "ORDERBY",
                        "key-count",
                        "LIMIT",
                        5,
                        "DESC",
                    ),
                    "n1",
                ): [
                    [0, {"key-count": 1}],
                    [1, {"key-count": 9}],
                ],
                (
                    (
                        "CLUSTER",
                        "SLOT-STATS",
                        "ORDERBY",
                        "key-count",
                        "LIMIT",
                        5,
                        "DESC",
                    ),
                    "n2",
                ): [[2, {"key-count": 5}]],
            },
        )
        rows = await ClusterAdmin(db).slot_stats(
            order_by="key-count", desc=True, limit=5
        )
        assert [r["slot"] for r in rows] == [1, 2, 0]

    @py_test_mark_asyncio
    async def test_order_by_limit_applies_after_merge(self):
        n1, n2 = _FakeNode("n1"), _FakeNode("n2")
        db = _FakeCluster(
            primaries=[n1, n2],
            replies={
                (("CLUSTER", "SLOT-STATS", "ORDERBY", "key-count", "LIMIT", 2), "n1"): [
                    [0, {"key-count": 1}],
                    [1, {"key-count": 9}],
                ],
                (("CLUSTER", "SLOT-STATS", "ORDERBY", "key-count", "LIMIT", 2), "n2"): [
                    [2, {"key-count": 5}]
                ],
            },
        )
        rows = await ClusterAdmin(db).slot_stats(order_by="key-count", limit=2)
        assert [r["slot"] for r in rows] == [0, 2]
        assert [r["key-count"] for r in rows] == [1, 5]

    @py_test_mark_asyncio
    async def test_slot_range_rows_are_not_reordered(self):
        n1 = _FakeNode("n1")
        db = _FakeCluster(
            primaries=[n1],
            replies={
                (("CLUSTER", "SLOT-STATS", "SLOTSRANGE", 0, 2), "n1"): [
                    [2, {"key-count": 0}],
                    [0, {"key-count": 0}],
                    [1, {"key-count": 0}],
                ]
            },
        )
        rows = await ClusterAdmin(db).slot_stats(slot_range=(0, 2))
        assert [r["slot"] for r in rows] == [2, 0, 1]


class TestMigrationArgs:
    def _admin(self, reply=None):
        db = _FakeStandalone(return_values=[reply if reply is not None else []])
        return ClusterAdmin(db), db

    @py_test_mark_asyncio
    async def test_status_defaults_to_all(self):
        admin, db = self._admin([])
        assert await admin.migration_status() == []
        assert db.calls[0][0] == ("CLUSTER", "MIGRATION", "STATUS", "ALL")

    @py_test_mark_asyncio
    async def test_status_by_task_id(self):
        admin, db = self._admin([])
        await admin.migration_status(task_id="abc")
        assert db.calls[0][0] == ("CLUSTER", "MIGRATION", "STATUS", "ID", "abc")

    @py_test_mark_asyncio
    async def test_status_rejects_id_and_all(self):
        admin, _ = self._admin()
        with pytest.raises(ValueError, match="not both"):
            await admin.migration_status("abc", all=True)

    @py_test_mark_asyncio
    async def test_cancel_defaults_to_all(self):
        admin, db = self._admin(0)
        assert await admin.migration_cancel() == 0
        assert db.calls[0][0] == ("CLUSTER", "MIGRATION", "CANCEL", "ALL")

    @py_test_mark_asyncio
    async def test_cancel_by_task_id(self):
        admin, db = self._admin(2)
        assert await admin.migration_cancel(task_id="abc") == 2
        assert db.calls[0][0] == ("CLUSTER", "MIGRATION", "CANCEL", "ID", "abc")

    @py_test_mark_asyncio
    async def test_cancel_rejects_id_and_all(self):
        admin, _ = self._admin()
        with pytest.raises(ValueError, match="not both"):
            await admin.migration_cancel("abc", all=True)

    @py_test_mark_asyncio
    async def test_import_rejects_odd_ranges(self):
        admin, _ = self._admin()
        with pytest.raises(ValueError, match="pairs"):
            await admin.migration_import(0, 1, 2)

    @py_test_mark_asyncio
    async def test_import_returns_task_id(self):
        admin, _ = self._admin(b"task-1")
        assert await admin.migration_import(0, 1, node=None) == "task-1"


class TestImportDestination:
    @py_test_mark_asyncio
    async def test_picks_a_primary_that_does_not_own_the_slot(self):
        owner, other = _FakeNode("owner"), _FakeNode("other")
        db = _FakeCluster(
            primaries=[owner, other],
            replies={
                (("CLUSTER", "SHARDS"), "owner"): [
                    {
                        "slots": [0, 100],
                        "nodes": [{"id": "id-owner", "role": "master"}],
                    }
                ],
                (("CLUSTER", "MYID"), "owner"): "id-owner",
                (("CLUSTER", "MYID"), "other"): "id-other",
                (("CLUSTER", "MIGRATION", "IMPORT", 50, 50), "other"): "task-9",
            },
        )
        task = await ClusterAdmin(db).migration_import(50, 50)
        assert task == "task-9"
        assert db.calls[-1][1]["target_nodes"] == [other]

    @py_test_mark_asyncio
    async def test_explicit_node_is_used(self):
        n1, n2 = _FakeNode("n1"), _FakeNode("n2")
        db = _FakeCluster(
            primaries=[n1, n2],
            replies={(("CLUSTER", "MIGRATION", "IMPORT", 5, 5), "n2"): "task-2"},
        )
        assert await ClusterAdmin(db).migration_import(5, 5, node=n2) == "task-2"

    @py_test_mark_asyncio
    async def test_raises_when_every_primary_owns_the_slot(self):
        node = _FakeNode("only")
        db = _FakeCluster(
            primaries=[node],
            replies={
                (("CLUSTER", "SHARDS"), "only"): [
                    {"slots": [0, 16383], "nodes": [{"id": "x", "role": "master"}]}
                ],
                (("CLUSTER", "MYID"), "only"): "x",
            },
        )
        with pytest.raises(ValueError, match="no primary can import"):
            await ClusterAdmin(db).migration_import(5, 5)

    @py_test_mark_asyncio
    async def test_raises_when_slot_owner_is_unknown(self):
        node = _FakeNode("only")
        db = _FakeCluster(primaries=[node], replies={})
        with pytest.raises(ValueError, match="cannot determine the owner"):
            await ClusterAdmin(db).migration_import(5, 5)


# ── capability probes ─────────────────────────────────────────────────────


class TestProbes:
    @py_test_mark_asyncio
    async def test_is_cluster_mode_true_when_info_has_state(self):
        db = _FakeStandalone(return_values=["cluster_state:ok\r\n"])
        assert await is_cluster_mode(db) is True

    @py_test_mark_asyncio
    async def test_is_cluster_mode_false_when_cluster_disabled(self):
        db = _FakeStandalone(
            side_effects=[Exception("This instance has cluster support disabled")]
        )
        assert await is_cluster_mode(db) is False

    @py_test_mark_asyncio
    async def test_is_cluster_mode_false_on_other_error(self):
        db = _FakeStandalone(side_effects=[RuntimeError("boom")])
        assert await is_cluster_mode(db) is False

    @py_test_mark_asyncio
    async def test_has_slot_stats_skips_probe_when_not_cluster(self):
        db = _FakeStandalone(side_effects=[Exception("cluster support disabled")])
        assert await has_slot_stats(db) is False
        assert len(db.calls) == 1

    @py_test_mark_asyncio
    async def test_has_slot_stats_true_when_command_succeeds(self):
        db = _FakeStandalone(return_values=["cluster_state:ok", []])
        assert await has_slot_stats(db) is True
        assert db.calls[1][0] == ("CLUSTER", "SLOT-STATS", "SLOTSRANGE", "0", "0")

    @py_test_mark_asyncio
    async def test_has_slot_stats_false_when_command_errors(self):
        db = _FakeStandalone(
            side_effects=[
                "cluster_state:ok",
                Exception("ERR wrong number of arguments"),
            ]
        )
        assert await has_slot_stats(db) is False

    @py_test_mark_asyncio
    async def test_has_migration_true_when_command_succeeds(self):
        db = _FakeStandalone(return_values=["cluster_state:ok", []])
        assert await has_migration(db) is True
        assert db.calls[1][0] == ("CLUSTER", "MIGRATION", "STATUS", "ALL")

    @py_test_mark_asyncio
    async def test_has_migration_false_when_command_errors(self):
        db = _FakeStandalone(
            side_effects=["cluster_state:ok", Exception("ERR unknown command")]
        )
        assert await has_migration(db) is False

    @py_test_mark_asyncio
    async def test_instance_methods_delegate(self):
        class _ByCommand(_FakeStandalone):
            async def execute_command(self, *args, **kwargs):
                self.calls.append((args, kwargs))
                if args[1] == "INFO":
                    return "cluster_state:ok"
                return []

        admin = ClusterAdmin(_ByCommand())
        assert await admin.is_cluster_mode() is True
        assert await admin.has_slot_stats() is True
        assert await admin.has_migration() is True
