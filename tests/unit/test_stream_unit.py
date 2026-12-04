# type: ignore
"""Fake-db coverage for RedisStream fallbacks and reply-shape parsing."""

from typing import Any, Callable, Optional

import pytest
from redis import ResponseError

from aredis_om import RedisStream
from aredis_om.model.stream import (
    StreamEntry,
    _flatten_pairs,
    _parse_entries,
    _parse_read_response,
    clear_stream_capability_cache,
)


def py_test_mark_asyncio(f):
    return pytest.mark.asyncio(f)


class FakeDB:
    def __init__(self, handler: Optional[Callable[..., Any]] = None):
        self.calls = []
        self._handler = handler

    async def execute_command(self, *args):
        self.calls.append(list(args))
        if self._handler is not None:
            return self._handler(*args)
        return None


@pytest.fixture(autouse=True)
def _reset_caps():
    clear_stream_capability_cache()
    yield
    clear_stream_capability_cache()


class TestSupports:
    @py_test_mark_asyncio
    async def test_empty_command_info_marks_missing_and_caches(self):
        db = FakeDB(lambda *a: [])
        stream = RedisStream(db, "s")

        assert await stream._supports("xackdel") is False
        assert await stream._supports("xackdel") is False
        assert db.calls == [["COMMAND", "INFO", "xackdel"]]

    @py_test_mark_asyncio
    async def test_nil_entry_marks_missing(self):
        stream = RedisStream(FakeDB(lambda *a: [None]), "s")

        assert await stream._supports("xnack") is False

    @py_test_mark_asyncio
    async def test_exception_marks_missing(self):
        def boom(*args):
            raise ResponseError("ERR unknown command")

        stream = RedisStream(FakeDB(boom), "s")

        assert await stream._supports("xnack") is False

    @py_test_mark_asyncio
    async def test_known_command_reports_true(self):
        stream = RedisStream(FakeDB(lambda *a: [1]), "s")

        assert await stream._supports("xnack") is True


class TestAdd:
    @py_test_mark_asyncio
    async def test_minid_approximate(self):
        db = FakeDB(lambda *a: "1-0")
        stream = RedisStream(db, "s")

        assert await stream.add({"a": 1}, minid="5-0") == "1-0"
        assert db.calls[-1] == ["XADD", "s", "MINID", "~", "5-0", "*", "a", 1]

    @py_test_mark_asyncio
    async def test_minid_exact(self):
        db = FakeDB(lambda *a: "1-0")
        stream = RedisStream(db, "s")

        await stream.add({"a": 1}, minid="5-0", approximate=False)
        assert db.calls[-1] == ["XADD", "s", "MINID", "5-0", "*", "a", 1]


class TestReadGroupArgs:
    @py_test_mark_asyncio
    async def test_unsupported_caps_warn_and_keep_other_options(self):
        def handler(*args):
            if args[-1] == "$":
                raise ResponseError("ERR syntax error")
            return []

        db = FakeDB(handler)
        stream = RedisStream(db, "s")

        with pytest.warns(UserWarning, match="MAXCOUNT"):
            await stream.read_group(
                "g",
                "c",
                count=1,
                block=10,
                noack=True,
                claim_min_idle=5,
                max_count=3,
                max_size=64,
            )

        assert db.calls[-1] == [
            "XREADGROUP",
            "GROUP",
            "g",
            "c",
            "COUNT",
            1,
            "BLOCK",
            10,
            "NOACK",
            "CLAIM",
            5,
            "STREAMS",
            "s",
            ">",
        ]


class TestCreateGroup:
    @py_test_mark_asyncio
    async def test_other_errors_propagate(self):
        def boom(*args):
            raise ResponseError("ERR boom")

        stream = RedisStream(FakeDB(boom), "s")

        with pytest.raises(ResponseError, match="boom"):
            await stream.create_group("g")


class TestDelete:
    @py_test_mark_asyncio
    async def test_delete_returns_count(self):
        db = FakeDB(lambda *a: 2)
        stream = RedisStream(db, "s")

        assert await stream.delete("1-0", "2-0") == 2
        assert db.calls[-1] == ["XDEL", "s", "1-0", "2-0"]


class TestAckAndDelete:
    @py_test_mark_asyncio
    async def test_scalar_reply_from_supported_command(self):
        def handler(*args):
            if args[0] == "COMMAND":
                return [1]
            return 4

        stream = RedisStream(FakeDB(handler), "s")

        assert await stream.ack_and_delete("g", "1-0", strategy="acked") == 4

    @py_test_mark_asyncio
    async def test_fallback_acks_then_deletes(self):
        def handler(*args):
            if args[0] == "COMMAND":
                return []
            if args[0] == "XACK":
                return 3
            return 1

        db = FakeDB(handler)
        stream = RedisStream(db, "s")

        assert await stream.ack_and_delete("g", "1-0", "2-0") == 3
        assert [call[0] for call in db.calls[-2:]] == ["XACK", "XDEL"]

    @py_test_mark_asyncio
    async def test_fallback_without_ids_skips_delete(self):
        def handler(*args):
            if args[0] == "COMMAND":
                return []
            return 0

        db = FakeDB(handler)
        stream = RedisStream(db, "s")

        assert await stream.ack_and_delete("g") == 0
        assert "XDEL" not in [call[0] for call in db.calls]


class TestDeleteEx:
    @py_test_mark_asyncio
    async def test_strategy_is_upper_cased(self):
        db = FakeDB(lambda *a: [2])
        stream = RedisStream(db, "s")

        assert await stream.delete_ex("1-0", strategy="delref") == 2
        assert db.calls[-1] == ["XDELEX", "s", "DELREF", "IDS", "1", "1-0"]

    @py_test_mark_asyncio
    async def test_fallback_deletes_with_xdel(self):
        def handler(*args):
            if args[0] == "COMMAND":
                return []
            return 1

        db = FakeDB(handler)
        stream = RedisStream(db, "s")

        assert await stream.delete_ex("1-0") == 1
        assert db.calls[-1] == ["XDEL", "s", "1-0"]


class TestNack:
    @py_test_mark_asyncio
    async def test_retry_appends_retrycount(self):
        def handler(*args):
            if args[0] == "COMMAND":
                return [1]
            return 1

        db = FakeDB(handler)
        stream = RedisStream(db, "s")

        assert await stream.nack("g", "c", "1-0", retry=True) == 1
        assert db.calls[-1] == [
            "XNACK",
            "s",
            "g",
            "SILENT",
            "IDS",
            "1",
            "1-0",
            "RETRYCOUNT",
            "0",
        ]

    @py_test_mark_asyncio
    async def test_unsupported_returns_zero_without_command(self):
        def handler(*args):
            if args[0] == "COMMAND":
                return []
            return 9

        db = FakeDB(handler)
        stream = RedisStream(db, "s")

        assert await stream.nack("g", "c", "1-0") == 0
        assert "XNACK" not in [call[0] for call in db.calls]


class TestClaimShapes:
    @py_test_mark_asyncio
    async def test_justid_accepts_tuples_lists_and_scalars(self):
        shapes = [("1-0", None), ["2-0", [("a", "1")]], "3-0"]
        stream = RedisStream(FakeDB(lambda *a: shapes), "s")

        entries = await stream.claim("g", "c", 0, "1-0", "2-0", "3-0", justid=True)

        assert entries == [
            StreamEntry("1-0", {}),
            StreamEntry("2-0", {"a": "1"}),
            StreamEntry("3-0", {}),
        ]


class TestTrim:
    @py_test_mark_asyncio
    async def test_strategy_and_minid(self):
        def handler(*args):
            if args[0] == "COMMAND":
                return [1]
            return 2

        db = FakeDB(handler)
        stream = RedisStream(db, "s")

        await stream.trim(minid="10-0", approximate=False, strategy="delref")
        assert db.calls[-1] == ["XTRIM", "s", "DELREF", "MINID", "10-0"]

        await stream.trim(minid="10-0")
        assert db.calls[-1] == ["XTRIM", "s", "MINID", "~", "10-0"]

    @py_test_mark_asyncio
    async def test_strategy_dropped_when_unsupported(self):
        def handler(*args):
            if args[0] == "COMMAND":
                return []
            return 1

        db = FakeDB(handler)
        stream = RedisStream(db, "s")

        await stream.trim(maxlen=2, approximate=True, strategy="acked")
        assert db.calls[-1] == ["XTRIM", "s", "MAXLEN", "~", 2]


class TestRangeCount:
    @py_test_mark_asyncio
    async def test_range_count(self):
        db = FakeDB(lambda *a: [])
        stream = RedisStream(db, "s")

        await stream.range("-", "+", count=2)
        assert db.calls[-1] == ["XRANGE", "s", "-", "+", "COUNT", 2]

    @py_test_mark_asyncio
    async def test_revrange_count(self):
        db = FakeDB(lambda *a: [])
        stream = RedisStream(db, "s")

        await stream.revrange("+", "-", count=3)
        assert db.calls[-1] == ["XREVRANGE", "s", "+", "-", "COUNT", 3]


class TestParseReadResponse:
    def test_dict_without_matching_key(self):
        assert _parse_read_response({"other": [("1-0", ["a", "1"])]}, "s") == []

    def test_unknown_shape_falls_back_to_entry_parsing(self):
        entries = _parse_read_response([("1-0", ["a", "1"])], "s")

        assert entries == [StreamEntry("1-0", {"a": "1"})]


class TestParseEntries:
    def test_empty(self):
        assert _parse_entries([]) == []

    def test_none_entry_is_skipped(self):
        assert _parse_entries([None]) == []

    def test_none_id_is_skipped(self):
        assert _parse_entries([(None, ["a", "1"])]) == []

    def test_flat_field_list_ignores_trailing_key(self):
        entries = _parse_entries([("1-0", ["a", "1", "b"])])

        assert entries == [StreamEntry("1-0", {"a": "1"})]


class TestFlattenPairs:
    def test_flat_list(self):
        assert _flatten_pairs(["a", 1, "b", 2]) == {"a": 1, "b": 2}

    def test_nested_list(self):
        assert _flatten_pairs([["a", 1], ["b", 2]]) == {"a": 1, "b": 2}

    def test_odd_length_list(self):
        assert _flatten_pairs(["a", 1, "b"]) == {}

    def test_empty_list(self):
        assert _flatten_pairs([]) == {}


class TestStreamEntry:
    def test_repr(self):
        assert repr(StreamEntry("1-0", {"a": "1"})) == (
            "StreamEntry(id='1-0', fields={'a': '1'})"
        )

    def test_equality(self):
        assert StreamEntry("1-0", {"a": "1"}) == StreamEntry("1-0", {"a": "1"})
        assert StreamEntry("1-0", {"a": "1"}) != StreamEntry("2-0", {"a": "1"})
        assert StreamEntry("1-0", {"a": "1"}) != {"id": "1-0"}
