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
    _num,
    _parse_snapshot,
    _str,
    has_hotkeys,
    hotkeys_start,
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
