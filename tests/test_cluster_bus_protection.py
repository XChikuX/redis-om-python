# type: ignore
"""Tests for ``check_cluster_bus_protection`` (cluster bus security advisory).

Unit tests use a fake cluster client (no I/O); integration tests need the
real 6-node cluster on ports 7001-7006 (``make redis_cluster").
"""

import warnings
from typing import Any, Dict, List, Optional, Tuple

import pytest
import redis as sync_redis
import redis.asyncio as aioredis

from aredis_om import Migrator
from aredis_om.checks import (
    CLUSTER_BUS_PROTECTED_MODE,
    TLS_CLUSTER,
    check_cluster_bus_protection,
    clear_cluster_bus_cache,
)

from ._sync_redis import cluster_required
from .conftest import py_test_mark_asyncio

# Cluster integration tests share the 6-node cluster with the other
# tests/test_cluster_*.py files; pin them to a single xdist worker.
pytestmark = pytest.mark.xdist_group(name="cluster")

CLUSTER_PORT = 7001

BUS_WARNING_MATCH = "cluster-bus-port-protected-mode"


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


if not cluster_available() and cluster_required():
    pytest.exit(
        "Redis cluster not available on port 7001 but REDIS_OM_CLUSTER_REQUIRED is set",
        returncode=1,
    )


# ── Fake cluster client (unit tests; no I/O) ──────────────────────────


class _FakeConfigResponder:
    """Stand-in for ``RedisCluster.execute_command`` answering CONFIG GET.

    Plain class with ``async def __call__`` (not ``AsyncMock``): unasync
    strips ``async`` in the sync mirror, so one object works in both
    flavours. Missing directives return an empty reply (Redis < 8.2 / Valkey
    behave the same).
    """

    def __init__(
        self,
        replies: Optional[Dict[str, Any]] = None,
        error: Optional[Exception] = None,
    ):
        self.replies: Dict[str, Any] = replies or {}
        self.error = error
        self.calls: List[Tuple[Tuple[Any, ...], Dict[str, Any]]] = []

    async def __call__(self, *args, **kwargs):
        self.calls.append((args, kwargs))
        if self.error is not None:
            raise self.error
        return self.replies.get(args[-1], [])


def fake_cluster_client(responder, default_node=None):
    """Build a RedisCluster-shaped object without running ``__init__``.

    Sync ``RedisCluster`` connects eagerly in ``__init__``, so the instance
    is made via ``__new__`` in both flavours and only the attributes the
    check reads are populated.
    """
    conn = aioredis.RedisCluster.__new__(aioredis.RedisCluster)
    conn.get_default_node = lambda: default_node
    conn.execute_command = responder
    return conn


@pytest.fixture(autouse=True)
def fresh_bus_cache():
    clear_cluster_bus_cache()
    yield
    clear_cluster_bus_cache()


# ── Unit tests ────────────────────────────────────────────────────────

OBSERVATION_CASES = [
    pytest.param(
        {
            CLUSTER_BUS_PROTECTED_MODE: [
                b"cluster-bus-port-protected-mode",
                b"yes",
            ],
            TLS_CLUSTER: [b"tls-cluster", b"yes"],
        },
        "yes",
        "yes",
        "protected",
        True,
        id="protected-resp2-flat-byte-pairs",
    ),
    pytest.param(
        {
            CLUSTER_BUS_PROTECTED_MODE: {b"cluster-bus-port-protected-mode": b"no"},
            TLS_CLUSTER: {b"tls-cluster": b"no"},
        },
        "no",
        "no",
        "unprotected",
        True,
        id="unprotected-resp3-dict",
    ),
    pytest.param(
        {
            CLUSTER_BUS_PROTECTED_MODE: [
                b"cluster-bus-port-protected-mode",
                b"yes",
            ],
            TLS_CLUSTER: {b"tls-cluster": b"no"},
        },
        "yes",
        "no",
        "inconsistent",
        True,
        id="inconsistent-mixed-reply-shapes",
    ),
    pytest.param(
        {
            CLUSTER_BUS_PROTECTED_MODE: [
                "cluster-bus-port-protected-mode",
                "no",
            ],
            TLS_CLUSTER: ["tls-cluster", "yes"],
        },
        "no",
        "yes",
        "redundant",
        True,
        id="redundant-str-pairs",
    ),
    pytest.param(
        {
            CLUSTER_BUS_PROTECTED_MODE: [
                b"cluster-bus-port-protected-mode",
                b"no",
            ],
        },
        "no",
        None,
        "unknown",
        False,
        id="tls-unobservable-is-silent",
    ),
]


@py_test_mark_asyncio
class TestStateClassification:
    @pytest.mark.parametrize(
        "replies,expected_protected,expected_tls,expected_state,should_warn",
        OBSERVATION_CASES,
    )
    async def test_observation_and_warning(
        self, replies, expected_protected, expected_tls, expected_state, should_warn
    ):
        conn = fake_cluster_client(_FakeConfigResponder(replies))
        if should_warn:
            with pytest.warns(UserWarning, match=BUS_WARNING_MATCH):
                obs = await check_cluster_bus_protection(conn)
        else:
            with warnings.catch_warnings():
                warnings.simplefilter("error")
                obs = await check_cluster_bus_protection(conn)
        assert obs == {
            CLUSTER_BUS_PROTECTED_MODE: expected_protected,
            TLS_CLUSTER: expected_tls,
            "state": expected_state,
        }

    async def test_unprotected_warning_explains_risk_and_suppression(self):
        conn = fake_cluster_client(
            _FakeConfigResponder(
                {
                    CLUSTER_BUS_PROTECTED_MODE: [
                        b"cluster-bus-port-protected-mode",
                        b"no",
                    ],
                    TLS_CLUSTER: [b"tls-cluster", b"no"],
                }
            )
        )
        with pytest.warns(UserWarning) as caught:
            await check_cluster_bus_protection(conn)
        message = str(caught[0].message)
        assert "unauthenticated" in message
        assert "filterwarnings" in message  # suppression recipe included


@py_test_mark_asyncio
class TestSilentPaths:
    async def test_non_cluster_client_is_not_probed(self):
        conn = aioredis.Redis()
        responder = _FakeConfigResponder()
        conn.execute_command = responder  # must not be called
        with warnings.catch_warnings():
            warnings.simplefilter("error")
            assert await check_cluster_bus_protection(conn) is None
        assert responder.calls == []

    async def test_denied_config_is_silent(self):
        conn = fake_cluster_client(
            _FakeConfigResponder(
                error=sync_redis.exceptions.ResponseError("CONFIG GET denied by ACL")
            )
        )
        with warnings.catch_warnings():
            warnings.simplefilter("error")
            assert await check_cluster_bus_protection(conn) is None

    async def test_pre_82_server_without_directives_is_silent(self):
        # No known directives: both CONFIG GETs return empty replies.
        conn = fake_cluster_client(_FakeConfigResponder())
        with warnings.catch_warnings():
            warnings.simplefilter("error")
            assert await check_cluster_bus_protection(conn) is None

    async def test_second_call_served_from_cache_without_warning(self):
        responder = _FakeConfigResponder(
            {
                CLUSTER_BUS_PROTECTED_MODE: [
                    b"cluster-bus-port-protected-mode",
                    b"no",
                ],
                TLS_CLUSTER: [b"tls-cluster", b"no"],
            }
        )
        conn = fake_cluster_client(responder)
        with pytest.warns(UserWarning, match=BUS_WARNING_MATCH):
            first = await check_cluster_bus_protection(conn)
        calls_after_first_probe = len(responder.calls)
        with warnings.catch_warnings():
            warnings.simplefilter("error")
            second = await check_cluster_bus_protection(conn)
        assert second == first
        assert len(responder.calls) == calls_after_first_probe

    async def test_cache_reset_rewarns(self):
        conn = fake_cluster_client(
            _FakeConfigResponder(
                {
                    CLUSTER_BUS_PROTECTED_MODE: [
                        b"cluster-bus-port-protected-mode",
                        b"no",
                    ],
                    TLS_CLUSTER: [b"tls-cluster", b"no"],
                }
            )
        )
        with pytest.warns(UserWarning, match=BUS_WARNING_MATCH):
            await check_cluster_bus_protection(conn)
        clear_cluster_bus_cache()
        with pytest.warns(UserWarning, match=BUS_WARNING_MATCH):
            await check_cluster_bus_protection(conn)

    async def test_config_pinned_to_default_node(self):
        node = object()
        responder = _FakeConfigResponder(
            {
                CLUSTER_BUS_PROTECTED_MODE: [
                    b"cluster-bus-port-protected-mode",
                    b"no",
                ],
                TLS_CLUSTER: [b"tls-cluster", b"no"],
            }
        )
        conn = fake_cluster_client(responder, default_node=node)
        with pytest.warns(UserWarning, match=BUS_WARNING_MATCH):
            await check_cluster_bus_protection(conn)
        assert responder.calls, "expected CONFIG GET calls"
        for _args, kwargs in responder.calls:
            assert kwargs.get("target_nodes") == [node]


# ── Integration tests (real cluster on 7001-7006) ─────────────────────


@pytest.mark.skipif(
    not cluster_available(), reason="Redis cluster not available on port 7001"
)
@py_test_mark_asyncio
class TestRealCluster:
    async def test_probe_reports_unprotected_state_and_warns_once(self):
        # docker-compose.cluster.yml pins --cluster-bus-port-protected-mode no
        # with tls-cluster off, so the cluster reports the waived state.
        conn = aioredis.RedisCluster(
            host="localhost", port=CLUSTER_PORT, decode_responses=True
        )
        try:
            with pytest.warns(UserWarning, match=BUS_WARNING_MATCH):
                obs = await check_cluster_bus_protection(conn)
            assert obs == {
                CLUSTER_BUS_PROTECTED_MODE: "no",
                TLS_CLUSTER: "no",
                "state": "unprotected",
            }
            # Second call: served from cache, no re-probe.
            with warnings.catch_warnings():
                warnings.simplefilter("error")
                assert await check_cluster_bus_protection(conn) == obs
        finally:
            await conn.aclose()

    async def test_migrator_run_emits_bus_advisory(self):
        conn = aioredis.RedisCluster(
            host="localhost", port=CLUSTER_PORT, decode_responses=True
        )
        try:
            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always")
                await Migrator(conn=conn).run()
            bus_warnings = [
                w
                for w in caught
                if issubclass(w.category, UserWarning)
                and BUS_WARNING_MATCH in str(w.message)
            ]
            assert bus_warnings, (
                "Migrator.run() should emit the cluster bus advisory on a "
                "cluster connection"
            )
        finally:
            await conn.aclose()
