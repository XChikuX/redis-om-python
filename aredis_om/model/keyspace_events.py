"""Keyspace event notification flags and helpers (Redis 2.8+).

The Redis keyspace notification system emits Pub/Sub messages when
certain events happen on the data set. Events are configured with the
``notify-keyspace-events`` configuration parameter and via the
``CONFIG SET`` command.

This module centralises the event flags as a constants module and
provides helpers for building flag combinations. It works on any
Redis 2.8+ instance — no special server version is required.

Common flag groups (Redis 8.8+ adds ``n``/``o``/``c``/``d``/``b``/``a``
and the subkey channels ``S``/``T``/``I``/``V``)::

    E   Keyevent events (fire on every event type)
    K   Keyspace events (fire on the actual key)
    g   Generic commands (DEL, EXPIRE, RENAME, ...)
    $   String commands
    l   List commands
    s   Set commands
    h   Hash commands
    z   Sorted set commands
    x   Expired events (events generated every time a key expires)
    e   Evicted events (events generated when a key is evicted)
    t   Stream commands
    d   Module commands (8.8+)
    b   Bitmap commands (8.8+)
    a   Array commands (8.8+)
    m   Key miss events
    n   New key events (8.8+)
    o   Overwritten key events (8.8+)
    c   Key type-changed events (8.8+)
    S   Subkeyspace channels — per-key, payload includes subkeys (8.8+)
    T   Subkeyevent channels — per-event, payload includes key+subkeys
    I   Per-subkey item channels — one message per affected subkey
    V   Subkey-space-event channels — payload lists affected subkeys
    A   Alias for all category toggles (g/$/l/s/h/z/x/e/t/d/b/a)

Redis 8.8 also introduced **subkey-level notifications** for the
hash-field and set-member TTL features. When one of the ``S``/``T``
``I``/``V`` flags is enabled, events carry the affected subkeys (hash
fields or set members) on dedicated channels::

    __subkeyspace@<db>__:<key>            payload: <event>|<subkeys>
    __subkeyevent@<db>__:<event>          payload: <len>:<key>|<subkeys>
    __subkeyspaceitem@<db>__:<key>\n<subkey>   payload: <event>
    __subkeyspaceevent@<db>__:<event>|<key>    payload: <subkeys>

where ``<subkeys>`` is length-prefixed: ``3:foo,5:hello``. Use the
channel/payload helpers in this module (``subkeyspace_channel``,
``parse_subkeyspace_payload``, ...) instead of parsing by hand.

Example::

    from aredis_om.model.keyspace_events import (
        KeyspaceEvents,
        build_flags,
        enable_keyspace_events,
    )

    flags = build_flags(
        KeyspaceEvents.KEYSPACE_PREFIX,
        KeyspaceEvents.GENERIC_COMMANDS,
        KeyspaceEvents.EXPIRED_EVENTS,
    )
    # flags = "Kgx"
    await enable_keyspace_events(db, flags)

Reference: https://redis.io/docs/latest/develop/pubsub/keyspace-notifications/
"""

from __future__ import annotations

from typing import Any

from ..connections import run_on_nodes


class KeyspaceEvents:
    """Constants for the keyspace notification flags.

    These flags are toggled via the ``notify-keyspace-events``
    configuration parameter (or the ``CONFIG SET`` command). See the
    [Redis docs][1] for the full specification.

    [1]: https://redis.io/docs/latest/develop/pubsub/keyspace-notifications/
    """

    # ── prefix toggles ────────────────────────────────────────────────
    KEYSPACE_PREFIX = "K"
    KEYEVENT_PREFIX = "E"
    ALL_KEY_EVENTS_ALIAS = "A"

    # ── category toggles ───────────────────────────────────────────────
    GENERIC_COMMANDS = "g"  # DEL, EXPIRE, RENAME, SORT, ...
    STRING_COMMANDS = "$"  # SET, SETRANGE, APPEND, INCR, ...
    LIST_COMMANDS = "l"  # LPUSH, RPUSH, LPOP, RPOP, ...
    SET_COMMANDS = "s"  # SADD, SREM, SPOP, SMOVE, ...
    HASH_COMMANDS = "h"  # HSET, HDEL, HINCRBY, ...
    SORTED_SET_COMMANDS = "z"  # ZADD, ZREM, ZINCRBY, ...
    STREAM_COMMANDS = "t"  # XADD, XDEL, XTRIM, ...
    MODULE_COMMANDS = "d"  # module commands (Redis 8.8+)
    BITMAP_COMMANDS = "b"  # bitmap commands (Redis 8.8+)
    ARRAY_COMMANDS = "a"  # array commands (Redis 8.8+)

    # ── special events ────────────────────────────────────────────────
    EXPIRED_EVENTS = "x"  # fired when a key expires
    EVICTED_EVENTS = "e"  # fired when a key is evicted by maxmemory
    KEY_MISS_EVENTS = "m"  # fired when a key is accessed but missing
    NEW_KEY_EVENTS = "n"  # fired when a new key is added (Redis 8.8+)
    OVERWRITTEN_EVENTS = "o"  # fired when a key is overwritten (Redis 8.8+)
    TYPE_CHANGED_EVENTS = "c"  # fired when a key's type changes (Redis 8.8+)

    # ── subkey channel toggles (Redis 8.8+) ───────────────────────────
    # These enable the __subkeyspace/__subkeyevent/__subkeyspaceitem/
    # __subkeyspaceevent channels that carry hash-field / set-member
    # subkeys alongside the event.
    SUBKEYSPACE = "S"  # __subkeyspace@<db>__:<key>
    SUBKEYEVENT = "T"  # __subkeyevent@<db>__:<event>
    SUBKEYSPACE_ITEM = "I"  # __subkeyspaceitem@<db>__:<key>\n<subkey>
    SUBKEYSPACE_EVENT = "V"  # __subkeyspaceevent@<db>__:<event>|<key>

    # ── builtin presets ───────────────────────────────────────────────
    ALL_EVENTS_PRESET = "AKE"  # all events, both prefix styles
    EXPIRATIONS_PRESET = "Ex"  # expired events only, keyevent prefix

    # ── event identifiers (the strings published on the channel) ──────
    GENERIC = "generic"
    STRING = "string"
    LIST = "list"
    SET = "set"
    HASH = "hash"
    ZSET = "zset"
    EXPIRED = "expired"
    EVICTED = "evicted"
    STREAM = "stream"
    MISS = "miss"
    NEW = "new"  # new key (Redis 8.8+)
    OVERWRITTEN = "overwritten"  # key overwritten (Redis 8.8+)
    TYPE_CHANGED = "type_changed"  # key type changed (Redis 8.8+)


# Backwards-compatible alias for older pyredis-om releases.
KeyspaceEventFlags = KeyspaceEvents


def build_flags(*flags: str) -> str:
    """Combine multiple keyspace event flags into a single string.

    Convenience wrapper for building ``notify-keyspace-events`` strings.
    Order does not matter; duplicate flags are removed.

    Example::

        from aredis_om.model.keyspace_events import (
            KeyspaceEvents,
            build_flags,
        )

        flags = build_flags(
            KeyspaceEvents.KEYSPACE_PREFIX,
            KeyspaceEvents.GENERIC_COMMANDS,
            KeyspaceEvents.EXPIRED_EVENTS,
        )
        # → "Kgx"
    """
    seen: set = set()
    out: list = []
    for f in flags:
        for ch in f:
            if ch not in seen:
                seen.add(ch)
                out.append(ch)
    return "".join(out)


# ── subkey notification helpers (Redis 8.8+) ─────────────────────────────


def serialize_subkeys(subkeys) -> str:
    """Encode subkey names in the server's length-prefixed format.

    ``["foo", "hello"]`` → ``"3:foo,5:hello"``. Bytes subkeys are
    decoded as UTF-8. This mirrors the payload format documented at
    https://redis.io/docs/latest/develop/pubsub/subkeyspace-notifications/
    """
    parts = []
    for sk in subkeys:
        if isinstance(sk, (bytes, bytearray)):
            sk = sk.decode("utf-8")
        sk = str(sk)
        parts.append(f"{len(sk.encode('utf-8'))}:{sk}")
    return ",".join(parts)


def parse_subkeys(payload: str) -> list:
    """Parse a length-prefixed subkey list (``"3:foo,5:hello"``).

    Returns the list of subkey strings. A length-prefix mismatch raises
    ``ValueError`` rather than returning silently-corrupted names.
    """
    if not payload:
        return []
    out = []
    for part in str(payload).split(","):
        length, sep, name = str(part).partition(":")
        if not sep:
            raise ValueError(f"malformed subkey payload segment: {part!r}")
        name_bytes = name.encode("utf-8")
        if len(name_bytes) != int(length):
            raise ValueError(
                f"subkey length prefix mismatch: expected {length}, "
                f"got {len(name_bytes)} for {name!r}"
            )
        out.append(name)
    return out


def subkeyspace_channel(db_id: int, key: str) -> str:
    """``__subkeyspace@<db>__:<key>`` — events for one key; the payload
    carries ``<event>|<subkeys>``."""
    return f"__subkeyspace@{db_id}__:{key}"


def subkeyevent_channel(db_id: int, event: str) -> str:
    """``__subkeyevent@<db>__:<event>`` — events for one event type;
    the payload carries ``<len>:<key>|<subkeys>``."""
    return f"__subkeyevent@{db_id}__:{event}"


def subkeyspaceitem_channel(db_id: int, key: str, subkey: str) -> str:
    """``__subkeyspaceitem@<db>__:<key>\n<subkey>`` — events for one
    key/subkey pair; the payload is the event name. Keys containing
    ``\n`` never publish on this channel (server-side safeguard)."""
    return f"__subkeyspaceitem@{db_id}__:{key}\n{subkey}"


def subkeyspaceevent_channel(db_id: int, event: str, key: str) -> str:
    """``__subkeyspaceevent@<db>__:<event>|<key>`` — events for one
    event/key pair; the payload is the subkey list. Events whose name
    contains ``|`` never publish on this channel (server-side
    safeguard)."""
    return f"__subkeyspaceevent@{db_id}__:{event}|{key}"


def parse_subkeyspace_payload(payload: str) -> tuple:
    """Split a ``__subkeyspace`` payload into ``(event, [subkeys])``."""
    event, sep, subkeys = str(payload).partition("|")
    if not sep:
        raise ValueError(f"malformed subkeyspace payload: {payload!r}")
    return event, parse_subkeys(subkeys)


def parse_subkeyevent_payload(payload: str) -> tuple:
    """Split a ``__subkeyevent`` payload into ``(key, [subkeys])``."""
    prefixed_key, sep, subkeys = str(payload).partition("|")
    if not sep:
        raise ValueError(f"malformed subkeyevent payload: {payload!r}")
    length, sep2, key = str(prefixed_key).partition(":")
    if not sep2:
        raise ValueError(f"malformed key prefix in subkeyevent payload: {payload!r}")
    if len(key.encode("utf-8")) != int(length):
        raise ValueError(
            f"key length prefix mismatch in subkeyevent payload: {payload!r}"
        )
    return key, parse_subkeys(subkeys)


async def enable_keyspace_events(db: Any, flags: str) -> bool:
    """Enable the given keyspace event flags via ``CONFIG SET``.

    Args:
        db: Active Redis client.
        flags: A non-empty flag string (e.g. ``"Kgx"``). Pass ``""`` to
            disable notifications.

    Returns ``True`` on success. The setting is per node: on a cluster it is
    applied to every node, because each node only publishes the events it
    executes. Reset it explicitly when finished if you don't want to affect
    other clients on the same server.
    """
    await run_on_nodes(
        db, "CONFIG", "SET", "notify-keyspace-events", flags, primaries_only=False
    )
    return True


async def disable_keyspace_events(db: Any) -> bool:
    """Disable keyspace notifications (sets flag string to ``""``)."""
    return await enable_keyspace_events(db, "")
