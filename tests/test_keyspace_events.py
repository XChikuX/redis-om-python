# type: ignore
"""Tests for KeyspaceEvents constants and enable_keyspace_events helper."""

import pytest

from aredis_om import get_redis_connection
from aredis_om.model.keyspace_events import (
    KeyspaceEvents,
    build_flags,
    disable_keyspace_events,
    enable_keyspace_events,
    parse_subkeyevent_payload,
    parse_subkeyspace_payload,
    parse_subkeys,
    serialize_subkeys,
    subkeyevent_channel,
    subkeyspace_channel,
    subkeyspaceevent_channel,
    subkeyspaceitem_channel,
)

from .conftest import py_test_mark_asyncio


class TestConstants:
    def test_prefix_constants(self):
        assert KeyspaceEvents.KEYSPACE_PREFIX == "K"
        assert KeyspaceEvents.KEYEVENT_PREFIX == "E"
        assert KeyspaceEvents.ALL_KEY_EVENTS_ALIAS == "A"

    def test_category_constants(self):
        assert KeyspaceEvents.GENERIC_COMMANDS == "g"
        assert KeyspaceEvents.STRING_COMMANDS == "$"
        assert KeyspaceEvents.LIST_COMMANDS == "l"
        assert KeyspaceEvents.SET_COMMANDS == "s"
        assert KeyspaceEvents.HASH_COMMANDS == "h"
        assert KeyspaceEvents.SORTED_SET_COMMANDS == "z"
        assert KeyspaceEvents.STREAM_COMMANDS == "t"

    def test_special_constants(self):
        assert KeyspaceEvents.EXPIRED_EVENTS == "x"
        assert KeyspaceEvents.EVICTED_EVENTS == "e"
        assert KeyspaceEvents.KEY_MISS_EVENTS == "m"
        assert KeyspaceEvents.NEW_KEY_EVENTS == "n"

    def test_redis_8_8_category_constants(self):
        assert KeyspaceEvents.MODULE_COMMANDS == "d"
        assert KeyspaceEvents.BITMAP_COMMANDS == "b"
        assert KeyspaceEvents.ARRAY_COMMANDS == "a"
        assert KeyspaceEvents.OVERWRITTEN_EVENTS == "o"
        assert KeyspaceEvents.TYPE_CHANGED_EVENTS == "c"
        assert KeyspaceEvents.OVERWRITTEN == "overwritten"
        assert KeyspaceEvents.TYPE_CHANGED == "type_changed"

    def test_subkey_channel_constants(self):
        assert KeyspaceEvents.SUBKEYSPACE == "S"
        assert KeyspaceEvents.SUBKEYEVENT == "T"
        assert KeyspaceEvents.SUBKEYSPACE_ITEM == "I"
        assert KeyspaceEvents.SUBKEYSPACE_EVENT == "V"

    def test_presets(self):
        assert KeyspaceEvents.ALL_EVENTS_PRESET == "AKE"
        assert KeyspaceEvents.EXPIRATIONS_PRESET == "Ex"


class TestBuildFlags:
    def test_basic_combination(self):
        flags = build_flags(
            KeyspaceEvents.KEYSPACE_PREFIX,
            KeyspaceEvents.GENERIC_COMMANDS,
            KeyspaceEvents.EXPIRED_EVENTS,
        )
        assert "".join(sorted(flags)) == "Kgx"

    def test_removes_duplicates(self):
        flags = build_flags(
            KeyspaceEvents.GENERIC_COMMANDS,
            KeyspaceEvents.GENERIC_COMMANDS,
        )
        assert flags == "g"

    def test_accepts_pre_joined_string(self):
        flags = build_flags("KE", "g", "KEx")
        # KEK, Eg, EKgx... deduplicated: K, E, g, x
        assert "".join(sorted(flags)) == "EKgx"

    def test_empty(self):
        assert build_flags() == ""

    def test_preset(self):
        flags = build_flags(KeyspaceEvents.ALL_EVENTS_PRESET)
        # "AKE" → sorted: AEK
        assert "".join(sorted(flags)) == "AEK"


class TestSubkeyHelpers:
    """Payload formats verified against
    https://redis.io/docs/latest/develop/pubsub/subkeyspace-notifications/
    and src/notify.c (Redis 8.12).
    """

    def test_serialize_subkeys(self):
        assert serialize_subkeys(["field1", "field2"]) == "6:field1,6:field2"
        assert serialize_subkeys([]) == ""

    def test_serialize_subkeys_bytes(self):
        assert serialize_subkeys([b"foo"]) == "3:foo"

    def test_parse_subkeys_roundtrip(self):
        payload = serialize_subkeys(["alpha", "b", "gamma-3"])
        assert parse_subkeys(payload) == ["alpha", "b", "gamma-3"]

    def test_parse_subkeys_docs_example(self):
        assert parse_subkeys("6:field1,6:field2") == ["field1", "field2"]

    def test_parse_subkeys_malformed(self):
        with pytest.raises(ValueError):
            parse_subkeys("field1")
        with pytest.raises(ValueError):
            parse_subkeys("99:field1")

    def test_channels(self):
        assert subkeyspace_channel(0, "myhash") == "__subkeyspace@0__:myhash"
        assert subkeyevent_channel(2, "hset") == "__subkeyevent@2__:hset"
        assert (
            subkeyspaceitem_channel(0, "myhash", "field1")
            == "__subkeyspaceitem@0__:myhash\nfield1"
        )
        assert (
            subkeyspaceevent_channel(1, "hset", "myhash")
            == "__subkeyspaceevent@1__:hset|myhash"
        )

    def test_parse_subkeyspace_payload(self):
        event, subkeys = parse_subkeyspace_payload("hset|6:field1,6:field2")
        assert event == "hset"
        assert subkeys == ["field1", "field2"]

    def test_parse_subkeyspace_payload_malformed(self):
        with pytest.raises(ValueError):
            parse_subkeyspace_payload("hset")

    def test_parse_subkeyevent_payload(self):
        key, subkeys = parse_subkeyevent_payload("6:myhash|6:field1,6:field2")
        assert key == "myhash"
        assert subkeys == ["field1", "field2"]

    def test_parse_subkeyevent_payload_malformed(self):
        with pytest.raises(ValueError):
            parse_subkeyevent_payload("myhash|hset")
        with pytest.raises(ValueError):
            parse_subkeyevent_payload("hset|6:field1")


class TestEnableDisable:
    @py_test_mark_asyncio
    async def test_enable_and_disable(self, key_prefix):
        db = get_redis_connection()
        # Set a known flag combo.
        await enable_keyspace_events(db, "Kgx")
        try:
            current = await db.config_get("notify-keyspace-events")
            # The server may report flags in uppercase or lowercase.
            value = (current.get("notify-keyspace-events") or "").upper()
            # Allow for ALIAS 'A' expanding.
            assert "K" in value or "AKE" in value or "E" in value
        finally:
            await disable_keyspace_events(db)

    @py_test_mark_asyncio
    async def test_disable_clears(self):
        db = get_redis_connection()
        # Enable then disable.
        await enable_keyspace_events(db, "Kgx")
        await disable_keyspace_events(db)
        current = await db.config_get("notify-keyspace-events")
        assert current.get("notify-keyspace-events") in ("", None)


class TestSubkeyPayloadEdgeCases:
    def test_empty_subkey_payload_is_an_empty_list(self):
        assert parse_subkeys("") == []

    def test_subkeyevent_payload_without_separator_raises(self):
        with pytest.raises(ValueError, match="malformed subkeyevent payload"):
            parse_subkeyevent_payload("3:foo")

    def test_subkeyevent_payload_with_wrong_key_length_raises(self):
        with pytest.raises(ValueError, match="key length prefix mismatch"):
            parse_subkeyevent_payload("9:foo|3:bar")
