import asyncio
import os
import random
from typing import Tuple
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

import pytest
from importlib.metadata import version as _pkg_version

from aredis_om import get_redis_connection
from aredis_om.model.model import model_registry

from ._sync_redis import get_sync_redis_connection

TEST_PREFIX = "redis-om:testing"

# Fallback for the rare case ``REDIS_OM_URL`` is unset: the same host/port
# redis-py (and therefore ``get_redis_connection()``) defaults to.
DEFAULT_REDIS_URL = "redis://localhost:6379"


def redis_url(**params) -> str:
    """The suite's Redis URL, with extra query-string parameters applied.

    Every test must talk to the same server as the rest of the suite — CI's
    Redis service listens on 6379, the local compose stack on 6380 — so
    anything that needs a URL builds it here instead of hardcoding a host
    and port. ``REDIS_OM_URL`` wins when set; otherwise this falls back to
    the same default as ``get_redis_connection()``.

    Pass ``param=None`` to remove a parameter (e.g. ``protocol=None`` for
    the “no protocol pinned” cases).
    """
    parsed = urlparse(os.environ.get("REDIS_OM_URL") or DEFAULT_REDIS_URL)
    query = dict(parse_qsl(parsed.query, keep_blank_values=True))
    for key, value in params.items():
        if value is None:
            query.pop(key, None)
        elif isinstance(value, bool):
            query[key] = "true" if value else "false"
        else:
            query[key] = str(value)
    return urlunparse(parsed._replace(query=urlencode(query)))


def redis_host_port() -> Tuple[str, int]:
    """``(host, port)`` of the suite's Redis, for positional client construction.

    Some tests must build clients positionally — ``from_url(...)`` with
    ``decode_responses=False`` still decodes RESP3 map keys — and those
    clients must target the suite's server rather than an invented one.
    """
    parsed = urlparse(redis_url())
    return parsed.hostname or "localhost", parsed.port or 6379


def _split_version(version: str):
    parts = []
    for piece in str(version).split(".")[:2]:
        try:
            parts.append(int(piece))
        except ValueError:
            parts.append(0)
    return (parts + [0, 0])[:2]


# RESP3 auto-negotiation and unified dict responses (``legacy_responses=False``)
# are redis-py 8.0+ features. On redis-py < 8.0 (e.g. 7.4.1, the version pinned
# by this repo's uv.lock) these code paths cannot be exercised. redisvl itself
# does NOT constrain redis-py below 8.0 — both redisvl 0.27.2 and 0.28.0 allow
# ``redis>=6.3.0,!=8.0.0,<9`` — so the suite is also run against redis-py
# 8.0.1 / 8.1.0 (see CLAUDE.md §9).
def _redis_py_at_least(major: int, minor: int = 0) -> bool:
    # Read the installed distribution version to avoid clashes with modules
    # that rebind the top-level ``redis`` name (e.g. aredis_om.redis).
    return _split_version(_pkg_version("redis")) >= [major, minor]


REDIS_PY_LT_8 = not _redis_py_at_least(8)

# Skip a test when running against redis-py < 8.0.
skip_redis_py_lt_8 = pytest.mark.skipif(
    REDIS_PY_LT_8,
    reason="requires redis-py >= 8.0 (RESP3 auto-negotiation / unified responses)",
)


def py_test_mark_asyncio(f):
    """Mark a test as async. Returns pytest.mark.asyncio(f) for decorator use."""
    return pytest.mark.asyncio(f)


def valkey_unsupported(feature: str):
    """Skip a test on Valkey: valkey-search does not support *feature*."""
    from ._sync_redis import is_valkey_server

    return pytest.mark.skipif(
        is_valkey_server(), reason=f"valkey-search does not support {feature}"
    )


# NOTE: We intentionally do NOT define a custom event_loop fixture.
# pytest-asyncio >= 0.21 handles event loop lifecycle automatically,
# and a custom fixture triggers "unclosed event loop" deprecation warnings.


@pytest.fixture
def redis():
    yield get_redis_connection()


def _delete_test_keys(prefix: str, conn):
    keys = []
    for key in conn.scan_iter(f"{prefix}:*"):
        keys.append(key)
    if keys:
        conn.delete(*keys)


def _drop_test_indexes(prefix: str, conn):
    """Drop every RediSearch index this suite created.

    ``_delete_test_keys`` only removes *keys* from the keyspace, but search
    index definitions are separate server-side objects: they survive
    ``FLUSHALL``-free key cleanup and accumulate across runs. Each test run
    creates indexes under a freshly randomised ``redis-om:testing:<rand>``
    prefix, so without this the server ends up holding tens of thousands of
    stale indexes. Beyond the memory cost, a bloated index catalogue slows
    down ``FT.CREATE``/``FT.INFO`` enough that
    ``_wait_for_index``'s seven-second budget expires before a freshly
    created index finishes its initial scan — which surfaces as spurious
    ``NotFoundError`` / ``SEARCH_INDEX_NOT_FOUND`` failures in tests that
    are perfectly healthy on a clean server.

    Only indexes owned by this suite (matching ``prefix``) are dropped;
    models with fixed index names (e.g. ``alias_person_test``) are left to
    the fixtures that manage them.
    """
    try:
        names = conn.execute_command("FT._LIST")
    except Exception:
        # Search module unavailable (plain OSS Redis/Valkey): nothing to drop.
        return
    for name in names:
        text = name.decode("utf-8") if isinstance(name, bytes) else str(name)
        if not text.startswith(prefix):
            continue
        try:
            conn.ft(text).dropindex(delete_documents=False)
        except Exception:
            pass


@pytest.fixture
def key_prefix(request, redis):
    key_prefix = f"{TEST_PREFIX}:{random.random()}"
    yield key_prefix


@pytest.fixture(scope="session", autouse=True)
def cleanup_keys(request):
    # Increment for every pytest-xdist worker
    conn = get_sync_redis_connection()
    once_key = f"{TEST_PREFIX}:cleanup_keys"
    conn.incr(once_key)

    yield

    # Delete keys and search indexes only once
    if conn.decr(once_key) == 0:
        _delete_test_keys(TEST_PREFIX, conn)
        _drop_test_indexes(TEST_PREFIX, conn)


@pytest.fixture(autouse=True)
def cleanup_model_registry():
    existing_models = set(model_registry)

    yield

    # Models defined inside test functions (e.g. ``class Inner``) register
    # as ``__main__.<Name>`` rather than ``tests.*``.  They hold references
    # to the test's ``redis`` fixture, which is torn down afterwards.  If
    # we leave them in ``model_registry`` a later test that reuses the same
    # class name will look up the dead connection and silently find no
    # results, causing brittle order-dependent failures.
    for key in list(model_registry):
        if key not in existing_models:
            model_registry.pop(key, None)
        else:
            # Module-level test models (e.g. ``tests.test_migrator_alias._PersonV1``)
            # are also stripped out between tests so that a bare
            # ``Migrator(conn=redis).run()`` in an unrelated test does not pick
            # them up and try to manage their indexes against the test's
            # single-node Redis. The fixtures that need them re-register the
            # class via ``_isolate_registry`` before each test runs.
            #
            # NOTE: match on the *module name* rather than a hardcoded
            # ``tests.`` prefix. The generated sync mirror lives under
            # ``tests_sync.``, so a literal ``tests.`` prefix would never
            # match there and the sync-mirror models would leak into the
            # global registry. A leaked ``tests_sync.test_migrator_alias._PersonV1``
            # shares the fixed index name ``alias_person_test`` with the async
            # module, so a bare ``Migrator().run()`` in another file (e.g.
            # ``test_migrator_index_flakiness.py``) would migrate it and race
            # the async alias tests on the same index — surfacing as
            # intermittent ``NotFoundError`` / ``SEARCH_INDEX_NOT_FOUND``.
            str_key = str(key)
            module_name = str_key.rsplit(".", 1)[0] if "." in str_key else str_key
            if module_name.endswith("test_migrator_alias") or module_name.endswith(
                "test_cluster_migrator_alias"
            ):
                model_registry.pop(key, None)
