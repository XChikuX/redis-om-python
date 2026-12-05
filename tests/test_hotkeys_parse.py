# type: ignore
"""Unit tests for ``aredis_om.hotkeys._parse_snapshot``.

These are pure, offline tests: they feed synthetic ``HOTKEYS GET`` replies
(straight from the Redis 8.6+ documentation) into the parser and assert the
resulting :class:`HotKeysSnapshot`. No live Redis is required.

The point is to pin down the parser independently of any server, so that when
a live test sees an empty snapshot we can tell whether the *server* returned
nothing or whether the *parser* dropped data.
"""

import pytest

from aredis_om.hotkeys import (
    HotKeysSnapshot,
    _merge_snapshots,
    _num,
    _parse_snapshot,
    _str,
    has_hotkeys,
    hotkeys_get,
    hotkeys_reset,
    hotkeys_start,
    hotkeys_stop,
)


def _resp2_flat() -> list:
    """A RESP2 (flat pair list) ``HOTKEYS GET`` reply, per the Redis docs."""
    return [
        "tracking-active",
        0,
        "sample-ratio",
        1,
        "selected-slots",
        [[0, 16383]],
        "all-commands-all-slots-us",
        103,
        "net-bytes-all-commands-all-slots",
        2042,
        "collection-start-time-unix-ms",
        1770824933147,
        "collection-duration-ms",
        1000,
        "total-cpu-time-user-ms",
        23,
        "total-cpu-time-sys-ms",
        7,
        "total-net-bytes",
        2038,
        "by-cpu-time-us",
        ["hotkey_001_counter", 29, "hotkey_001", 25],
        "by-net-bytes",
        ["hotkey_001", 446, "hotkey_002", 328],
    ]


def _resp3_dict() -> dict:
    """A RESP3 (map) ``HOTKEYS GET`` reply.

    Nested sections arrive as flat lists (the parser also handles dict
    sections via :func:`_pairs_to_tuples`).
    """
    return {
        "tracking-active": 0,
        "sample-ratio": 1,
        "collection-duration-ms": 1000,
        "total-cpu-time-user-ms": 23,
        "total-cpu-time-sys-ms": 7,
        "total-net-bytes": 2038,
        "by-cpu-time-us": ["hotkey_001", 25],
        "by-net-bytes": ["hotkey_001", 446],
    }


def test_parse_resp2_flat_list():
    snap = _parse_snapshot(_resp2_flat())

    assert isinstance(snap, HotKeysSnapshot)
    assert snap.tracking_active is False
    assert snap.sample_ratio == 1
    assert snap.duration_ms == 1000
    assert snap.total_cpu_user_ms == 23
    assert snap.total_cpu_sys_ms == 7
    assert snap.total_net_bytes == 2038
    assert snap.top_by_cpu == [("hotkey_001_counter", 29), ("hotkey_001", 25)]
    assert snap.top_by_net == [("hotkey_001", 446), ("hotkey_002", 328)]

    # ``raw`` must contain the metadata keys a live test checks for.
    assert "sample-ratio" in snap.raw
    assert "collection-duration-ms" in snap.raw


def test_parse_resp3_dict():
    snap = _parse_snapshot(_resp3_dict())

    assert snap.sample_ratio == 1
    assert snap.duration_ms == 1000
    assert snap.total_cpu_user_ms == 23
    assert snap.top_by_cpu == [("hotkey_001", 25)]
    assert snap.top_by_net == [("hotkey_001", 446)]
    assert "sample-ratio" in snap.raw


def test_parse_resp3_dict_wrapped_in_list():
    # redis-py 8 sometimes wraps the map in a one-element list.
    snap = _parse_snapshot([_resp3_dict()])
    assert snap.duration_ms == 1000
    assert "sample-ratio" in snap.raw


def test_parse_resp2_flat_wrapped_in_list():
    # redis-py 7.4.1 wraps the RESP2 flat pair list in a one-element outer
    # list: [["tracking-active", 0, "sample-ratio", 1, ...]]. This is the
    # shape produced by a live Redis 8.8.0 server under redis-py 7.4.1 with
    # ``decode_responses=True`` (protocol 2 / default).
    snap = _parse_snapshot([_resp2_flat()])
    assert isinstance(snap, HotKeysSnapshot)
    assert snap.tracking_active is False
    assert snap.sample_ratio == 1
    assert snap.duration_ms == 1000
    assert snap.total_cpu_user_ms == 23
    assert snap.total_cpu_sys_ms == 7
    assert snap.total_net_bytes == 2038
    assert snap.top_by_cpu == [("hotkey_001_counter", 29), ("hotkey_001", 25)]
    assert snap.top_by_net == [("hotkey_001", 446), ("hotkey_002", 328)]
    assert "sample-ratio" in snap.raw
    assert "collection-duration-ms" in snap.raw


@pytest.mark.parametrize("empty", [None, [], {}])
def test_parse_empty_reply_returns_default(empty):
    snap = _parse_snapshot(empty)
    assert snap.raw == {}
    assert snap.duration_ms == 0
    assert snap.tracking_active is False
    assert snap.top_by_cpu == []
    assert snap.top_by_net == []


class _FakeDb:
    def __init__(self, *, return_value=None, side_effect=None):
        self.calls = []
        self._return_value = return_value
        self._side_effect = side_effect

    async def execute_command(self, *args):
        self.calls.append(args)
        if self._side_effect is not None:
            raise self._side_effect
        return self._return_value


def py_test_mark_asyncio(f):
    return pytest.mark.asyncio(f)


class TestSnapshotRepr:
    def test_includes_totals_and_section_sizes(self):
        snap = HotKeysSnapshot(
            tracking_active=True,
            total_cpu_user_ms=3,
            total_cpu_sys_ms=4,
            total_net_bytes=9,
            top_by_cpu=[("k", 1)],
            top_by_net=[("k", 2)],
        )
        assert repr(snap) == (
            "HotKeysSnapshot(active=True, cpu_ms=7, net_bytes=9, "
            "top_by_cpu=1, top_by_net=1)"
        )


class TestScalarHelpers:
    def test_str_decodes_bytes(self):
        assert _str(b"cpu") == "cpu"

    def test_num_decodes_bytes(self):
        assert _num(b"42") == 42


class TestHotkeysStartArgs:
    @py_test_mark_asyncio
    async def test_slots_restrict_sampling(self):
        db = _FakeDb()
        assert (
            await hotkeys_start(
                db,
                metrics=["cpu", "net"],
                top_k=5,
                duration_seconds=2,
                sample_ratio=3,
                slots=[0, 1],
            )
            is True
        )
        assert db.calls == [
            (
                "HOTKEYS",
                "START",
                "METRICS",
                2,
                "CPU",
                "NET",
                "COUNT",
                5,
                "DURATION",
                2,
                "SAMPLE",
                3,
                "SLOTS",
                2,
                0,
                1,
            )
        ]


class TestHasHotkeys:
    @py_test_mark_asyncio
    async def test_false_when_probe_raises(self):
        db = _FakeDb(side_effect=RuntimeError("connection refused"))
        assert await has_hotkeys(db) is False


class _Node:
    def __init__(self, name, reply=None):
        self.name = name
        self.reply = reply


class _FakeClusterDb:
    def __init__(self, primaries, replicas=()):
        self.primaries = list(primaries)
        self.replicas = list(replicas)
        self.calls = []

    def get_primaries(self):
        return list(self.primaries)

    def get_nodes(self):
        return self.primaries + self.replicas

    def get_default_node(self):
        return self.primaries[0]

    async def execute_command(self, *args, target_nodes=None):
        self.calls.append((args, [n.name for n in target_nodes]))
        return target_nodes[0].reply


def _shard_reply(cpu_user, cpu_sys, net, by_cpu, by_net, all_cpu=0):
    return {
        "tracking-active": 0,
        "sample-ratio": 1,
        "selected-slots": [[0, 5460]],
        "all-commands-all-slots-us": all_cpu,
        "collection-duration-ms": 1000,
        "total-cpu-time-user-ms": cpu_user,
        "total-cpu-time-sys-ms": cpu_sys,
        "total-net-bytes": net,
        "by-cpu-time-us": by_cpu,
        "by-net-bytes": by_net,
    }


class TestHotkeysOnCluster:
    @py_test_mark_asyncio
    async def test_start_stop_reset_run_on_every_primary(self):
        db = _FakeClusterDb([_Node("n1"), _Node("n2"), _Node("n3")])

        assert await hotkeys_start(db, duration_seconds=2) is True
        assert await hotkeys_stop(db) is True
        assert await hotkeys_reset(db) is True

        assert [[n for _, n in db.calls[i : i + 3]] for i in range(0, 9, 3)] == [
            [["n1"], ["n2"], ["n3"]],
            [["n1"], ["n2"], ["n3"]],
            [["n1"], ["n2"], ["n3"]],
        ]
        assert {db.calls[i][0][1] for i in range(9)} == {"START", "STOP", "RESET"}

    @py_test_mark_asyncio
    async def test_get_merges_per_shard_replies(self):
        db = _FakeClusterDb(
            [
                _Node(
                    "n1",
                    _shard_reply(21, 11, 34279, ["hot", 31, "a", 5], ["hot", 300], 735),
                ),
                _Node(
                    "n2",
                    _shard_reply(26, 7, 33018, ["hot", 30, "b", 4], ["hot", 300], 804),
                ),
                _Node("n3", None),
            ]
        )

        snap = await hotkeys_get(db)

        assert snap.total_cpu_user_ms == 47
        assert snap.total_cpu_sys_ms == 18
        assert snap.total_net_bytes == 67297
        assert snap.raw["all-commands-all-slots-us"] == 1539
        # The same key is hot on two shards: summed, then re-ranked.
        assert snap.top_by_cpu == [("hot", 61), ("a", 5), ("b", 4)]
        assert snap.top_by_net == [("hot", 600)]


def _snap(**kwargs):
    return HotKeysSnapshot(**kwargs)


class TestMergeSnapshots:
    def test_single_snapshot_is_returned_unchanged(self):
        only = _snap(total_net_bytes=5, top_by_net=[("k", 5)])

        assert _merge_snapshots([only]) is only

    def test_totals_are_summed(self):
        merged = _merge_snapshots(
            [
                _snap(
                    duration_ms=100,
                    total_cpu_user_ms=1,
                    total_cpu_sys_ms=2,
                    total_net_bytes=3,
                ),
                _snap(
                    duration_ms=250,
                    total_cpu_user_ms=10,
                    total_cpu_sys_ms=20,
                    total_net_bytes=30,
                ),
            ]
        )

        assert (merged.total_cpu_user_ms, merged.total_cpu_sys_ms) == (11, 22)
        assert merged.total_net_bytes == 33
        assert merged.duration_ms == 250

    def test_tracking_active_is_any(self):
        snaps = [_snap(tracking_active=False), _snap(tracking_active=True)]

        assert _merge_snapshots(snaps).tracking_active is True
        assert _merge_snapshots(snaps[:1]).tracking_active is False

    def test_top_k_is_the_ranked_union_of_every_shard_list(self):
        # The server does not echo K, so a short list on one shard must not
        # truncate keys another shard reported.
        snaps = [
            _snap(top_by_cpu=[("a", 1)], top_by_net=[("a", 1), ("b", 2)]),
            _snap(top_by_cpu=[("c", 9)], top_by_net=[("c", 3), ("d", 4)]),
        ]

        merged = _merge_snapshots(snaps)

        assert merged.top_by_cpu == [("c", 9), ("a", 1)]
        assert merged.top_by_net == [("d", 4), ("c", 3), ("b", 2), ("a", 1)]

    def test_keys_hot_on_several_shards_are_summed_and_ranked(self):
        snaps = [
            _snap(top_by_net=[("a", 1), ("b", 5)]),
            _snap(top_by_net=[("a", 10), ("c", 2)]),
            _snap(top_by_net=[("a", 2)]),
        ]

        assert _merge_snapshots(snaps).top_by_net == [("a", 13), ("b", 5), ("c", 2)]

    def test_equal_values_keep_a_deterministic_order(self):
        snaps = [
            _snap(top_by_cpu=[("a", 1), ("b", 1)]),
            _snap(top_by_cpu=[("c", 1)]),
        ]

        assert _merge_snapshots(snaps).top_by_cpu == [("a", 1), ("b", 1), ("c", 1)]

    def test_raw_keeps_first_value_and_sums_known_counters(self):
        first = _parse_snapshot(_shard_reply(1, 1, 1, [], [], 10))
        second = _parse_snapshot(_shard_reply(1, 1, 1, [], [], 20))
        second.raw["future-field"] = "x"
        second.raw["selected-slots"] = [[5461, 16383]]

        merged = _merge_snapshots([first, second])

        assert merged.raw["all-commands-all-slots-us"] == 30
        assert merged.raw["selected-slots"] == [[0, 5460]]
        # A field only a later shard reports is still kept.
        assert merged.raw["future-field"] == "x"
