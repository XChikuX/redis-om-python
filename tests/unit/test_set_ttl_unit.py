# type: ignore
"""Unit tests for SetMemberTTL — arg construction and reply parsing.

These tests exercise ``_build_args``, ``_parse_ints``, the public
``SetMemberTTL`` methods, and the ``has_set_member_ttl`` probe through
fake ``db`` clients, so no live Redis is required.

End-to-end coverage lives in ``tests/test_set_ttl.py``.
"""

import pytest

from aredis_om.model.set_ttl import (
    SetMemberTTL,
    _build_args,
    _parse_ints,
    has_set_member_ttl,
)


def py_test_mark_asyncio(f):
    return pytest.mark.asyncio(f)


# ── fake client ──────────────────────────────────────────────────────────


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


# ── _build_args ──────────────────────────────────────────────────────────


class TestBuildArgs:
    def test_expire(self):
        args = _build_args("SEXPIRE", "k", 60, ("a", "b"), None)
        assert args == ["SEXPIRE", "k", 60, "MEMBERS", 2, "a", "b"]

    def test_condition(self):
        args = _build_args("SEXPIRE", "k", 60, ("a",), "nx")
        assert args == ["SEXPIRE", "k", 60, "NX", "MEMBERS", 1, "a"]

    def test_condition_case_insensitive(self):
        args = _build_args("SPEXPIRE", "k", 100, ("a",), "gt")
        assert args == ["SPEXPIRE", "k", 100, "GT", "MEMBERS", 1, "a"]

    def test_read_commands_omit_value_and_condition(self):
        for cmd in ("STTL", "SPTTL", "SEXPIRETIME", "SPEXPIRETIME", "SPERSIST"):
            args = _build_args(cmd, "k", None, ("a", "b"), None)
            assert args == [cmd, "k", "MEMBERS", 2, "a", "b"]

    def test_expireat(self):
        args = _build_args("SEXPIREAT", "k", 1700000000, ("a",), "XX")
        assert args == [
            "SEXPIREAT",
            "k",
            1700000000,
            "XX",
            "MEMBERS",
            1,
            "a",
        ]

    def test_no_members_raises(self):
        with pytest.raises(ValueError, match="at least one member"):
            _build_args("SEXPIRE", "k", 60, (), None)

    def test_bad_condition_raises(self):
        with pytest.raises(ValueError, match="condition"):
            _build_args("SEXPIRE", "k", 60, ("a",), "XXG")

    def test_value_coerced_to_int(self):
        args = _build_args("SEXPIRE", "k", 60.0, ("a",), None)
        assert args == ["SEXPIRE", "k", 60, "MEMBERS", 1, "a"]


# ── _parse_ints ──────────────────────────────────────────────────────────


class TestParseInts:
    def test_ints(self):
        assert _parse_ints([1, -1, -2]) == [1, -1, -2]

    def test_strings(self):
        assert _parse_ints(["1", "2", "-2"]) == [1, 2, -2]

    def test_bytes(self):
        assert _parse_ints([b"1", b"-2"]) == [1, -2]

    def test_none(self):
        assert _parse_ints(None) == []

    def test_empty(self):
        assert _parse_ints([]) == []

    def test_scalar(self):
        assert _parse_ints("3") == [3]


# ── SetMemberTTL methods via fake db ─────────────────────────────────────


class TestSetMemberTTLCommands:
    @py_test_mark_asyncio
    async def test_expire(self):
        db = _FakeDb(return_value=[1, 1, -2])
        ttl = SetMemberTTL(db)
        out = await ttl.expire("k", 300, "alice", "bob", "ghost")
        assert out == [1, 1, -2]
        assert db.calls == [
            ("SEXPIRE", "k", 300, "MEMBERS", 3, "alice", "bob", "ghost")
        ]

    @py_test_mark_asyncio
    async def test_expire_condition_kwarg(self):
        db = _FakeDb(return_value=[0])
        ttl = SetMemberTTL(db)
        out = await ttl.expire("k", 300, "alice", condition="XX")
        assert out == [0]
        assert db.calls == [("SEXPIRE", "k", 300, "XX", "MEMBERS", 1, "alice")]

    @py_test_mark_asyncio
    async def test_pexpire(self):
        db = _FakeDb(return_value=[1])
        ttl = SetMemberTTL(db)
        out = await ttl.pexpire("k", 1500, "a")
        assert out == [1]
        assert db.calls == [("SPEXPIRE", "k", 1500, "MEMBERS", 1, "a")]

    @py_test_mark_asyncio
    async def test_expireat(self):
        db = _FakeDb(return_value=[2])
        ttl = SetMemberTTL(db)
        out = await ttl.expireat("k", 1700000000, "a")
        assert out == [2]
        assert db.calls == [("SEXPIREAT", "k", 1700000000, "MEMBERS", 1, "a")]

    @py_test_mark_asyncio
    async def test_pexpireat_with_condition(self):
        db = _FakeDb(return_value=[1])
        ttl = SetMemberTTL(db)
        out = await ttl.pexpireat("k", 1700000000000, "a", condition="LT")
        assert out == [1]
        assert db.calls == [("SPEXPIREAT", "k", 1700000000000, "LT", "MEMBERS", 1, "a")]

    @py_test_mark_asyncio
    async def test_ttl(self):
        db = _FakeDb(return_value=[60, -1, -2])
        ttl = SetMemberTTL(db)
        out = await ttl.ttl("k", "a", "b", "c")
        assert out == [60, -1, -2]
        assert db.calls == [("STTL", "k", "MEMBERS", 3, "a", "b", "c")]

    @py_test_mark_asyncio
    async def test_pttl(self):
        db = _FakeDb(return_value=[1500])
        ttl = SetMemberTTL(db)
        out = await ttl.pttl("k", "a")
        assert out == [1500]
        assert db.calls == [("SPTTL", "k", "MEMBERS", 1, "a")]

    @py_test_mark_asyncio
    async def test_expiretime(self):
        db = _FakeDb(return_value=[1700000060])
        ttl = SetMemberTTL(db)
        out = await ttl.expiretime("k", "a")
        assert out == [1700000060]
        assert db.calls == [("SEXPIRETIME", "k", "MEMBERS", 1, "a")]

    @py_test_mark_asyncio
    async def test_pexpiretime(self):
        db = _FakeDb(return_value=[1700000060000])
        ttl = SetMemberTTL(db)
        out = await ttl.pexpiretime("k", "a")
        assert out == [1700000060000]
        assert db.calls == [("SPEXPIRETIME", "k", "MEMBERS", 1, "a")]

    @py_test_mark_asyncio
    async def test_persist(self):
        db = _FakeDb(return_value=[1, -1, -2])
        ttl = SetMemberTTL(db)
        out = await ttl.persist("k", "a", "b", "c")
        assert out == [1, -1, -2]
        assert db.calls == [("SPERSIST", "k", "MEMBERS", 3, "a", "b", "c")]

    @py_test_mark_asyncio
    async def test_no_members_raises(self):
        ttl = SetMemberTTL(_FakeDb())
        with pytest.raises(ValueError, match="at least one member"):
            await ttl.ttl("k")

    @py_test_mark_asyncio
    async def test_bad_condition_raises(self):
        ttl = SetMemberTTL(_FakeDb())
        with pytest.raises(ValueError, match="condition"):
            await ttl.expire("k", 60, "a", condition="BAD")

    @py_test_mark_asyncio
    async def test_string_results_coerced(self):
        # RESP2 servers may reply with bulk strings.
        db = _FakeDb(return_value=["1", "-2"])
        ttl = SetMemberTTL(db)
        assert await ttl.ttl("k", "a", "b") == [1, -2]


# ── has_set_member_ttl probe ─────────────────────────────────────────────


class TestHasSetMemberTtl:
    @py_test_mark_asyncio
    async def test_true_on_known_command(self):
        db = _FakeDb(return_value={"sexpire": {"name": "sexpire"}})
        assert await has_set_member_ttl(db) is True
        assert db.calls == [("COMMAND", "INFO", "sexpire")]

    @py_test_mark_asyncio
    async def test_false_on_parser_error(self):
        # redis-py's COMMAND INFO callback raises TypeError for unknown
        # commands on some versions — the probe must treat that as False.
        db = _FakeDb(side_effect=TypeError("'NoneType' object is not subscriptable"))
        assert await has_set_member_ttl(db) is False

    @py_test_mark_asyncio
    async def test_false_on_server_error(self):
        db = _FakeDb(side_effect=RuntimeError("ERR unknown command"))
        assert await has_set_member_ttl(db) is False

    @py_test_mark_asyncio
    async def test_false_on_empty_reply(self):
        db = _FakeDb(return_value={})
        assert await has_set_member_ttl(db) is False
