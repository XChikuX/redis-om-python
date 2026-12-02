import warnings
from typing import Any, Dict, Optional
from weakref import WeakKeyDictionary

from redis.exceptions import AuthenticationError

from aredis_om.connections import get_redis_connection
from . import redis

_command_cache: WeakKeyDictionary = WeakKeyDictionary()

# Observed cluster-bus configuration per client. Values are the observation
# dict returned by ``check_cluster_bus_protection`` or ``None`` once it has
# been established that the server exposes neither setting.
_cluster_bus_cache: WeakKeyDictionary = WeakKeyDictionary()

# Sentinel distinguishing "never probed" from "probed, found nothing".
_NOT_PROBED: Any = object()

CLUSTER_BUS_PROTECTED_MODE = "cluster-bus-port-protected-mode"
TLS_CLUSTER = "tls-cluster"


def clear_command_cache():
    _command_cache.clear()


def clear_cluster_bus_cache():
    """Forget observed cluster-bus configurations (used by tests)."""
    _cluster_bus_cache.clear()


def _as_text(value: Any) -> Any:
    if isinstance(value, bytes):
        return value.decode("utf-8", "replace")
    return value


async def _read_config(conn, name: str) -> Optional[str]:
    """Read one server config setting, best effort.

    ``CONFIG GET`` is sent to the default node on cluster clients (it is a
    keyless command, so redis-py would otherwise pick a random node) and is
    allowed to fail: managed services often disable CONFIG, older servers do
    not know newer directives, and ACLs may deny it. Any failure means "not
    observable" rather than an error.
    """
    kwargs: Dict[str, Any] = {}
    get_default_node = getattr(conn, "get_default_node", None)
    if callable(get_default_node):
        node = get_default_node()
        if node is not None:
            kwargs["target_nodes"] = [node]
    try:
        result = await conn.execute_command("CONFIG", "GET", name, **kwargs)
    except Exception:  # best effort by design: managed/proxied servers deny CONFIG
        return None
    if isinstance(result, dict):
        for key, value in result.items():
            if _as_text(key) == name:
                return _as_text(value)
        return None
    # RESP2 flat [key, value, ...] replies (and bytes variants) end up here.
    if isinstance(result, (list, tuple)):
        items = [_as_text(item) for item in result]
        for idx in range(0, len(items) - 1, 2):
            if items[idx] == name:
                return items[idx + 1]
    return None


def _classify_cluster_bus(protected: Optional[str], tls: Optional[str]) -> str:
    """Map the two settings onto a named configuration state."""
    if protected == "yes" and tls == "yes":
        return "protected"
    if protected == "no" and tls == "no":
        return "unprotected"
    if protected == "yes" and tls == "no":
        return "inconsistent"
    if protected == "no" and tls == "yes":
        return "redundant"
    return "unknown"


_CLUSTER_BUS_MESSAGES = {
    # Both states are reported (see docs/cluster.mdx): the unprotected state
    # is a security advisory, the protected one an informational notice.
    "protected": (
        "Redis Cluster reports cluster-bus-port-protected-mode=yes with "
        "tls-cluster=yes: the cluster bus is authenticated with TLS. Client "
        "connections made by this library are unaffected. Nodes in this "
        "configuration refuse to start without valid cluster TLS certificates."
    ),
    "unprotected": (
        "Redis Cluster reports cluster-bus-port-protected-mode=no with "
        "tls-cluster=no: the cluster bus is unauthenticated. Any host that "
        "can reach a cluster bus port (client port + 10000, or "
        "--cluster-port) can join the cluster and speak the cluster "
        "protocol. This is safe only when bus ports are unreachable from "
        "untrusted hosts (firewall, VPN, or private network); otherwise "
        "enable tls-cluster, or keep the waiver confined to test "
        "environments."
    ),
    "inconsistent": (
        "Redis Cluster reports cluster-bus-port-protected-mode=yes with "
        "tls-cluster=no. Redis 8.12+ refuses to start a cluster node in "
        "this state, so the server is either older than 8.12 or fronted by "
        "a proxy that masks its configuration. Verify the node "
        "configuration directly."
    ),
    "redundant": (
        "Redis Cluster reports cluster-bus-port-protected-mode=no but "
        "tls-cluster=yes. TLS authenticates the bus anyway; the waiver has "
        "no effect and can be removed."
    ),
}


async def check_cluster_bus_protection(conn) -> Optional[Dict[str, Any]]:
    """Observe how a Redis Cluster authenticates its cluster bus port.

        Reads ``cluster-bus-port-protected-mode`` and ``tls-cluster`` (best
    effort, pinned to the default node) and emits a one-time ``UserWarning``
    per connection describing whichever configuration it finds. Called
    automatically on the first model query and by ``Migrator().run()``; safe
    to call directly on any client from ``get_redis_connection()``.

    Returns ``{cluster-bus-port-protected-mode, tls-cluster, state}`` where
    ``state`` is ``protected``/``unprotected``/``inconsistent``/``redundant``/
    ``unknown``, or ``None`` for non-cluster clients or servers that do not
    expose the settings (Redis < 8.2, Valkey, CONFIG GET denied).
    """
    if not isinstance(conn, redis.RedisCluster):
        return None
    cached = _cluster_bus_cache.get(conn, _NOT_PROBED)
    if cached is not _NOT_PROBED:
        return cached

    protected = await _read_config(conn, CLUSTER_BUS_PROTECTED_MODE)
    tls = await _read_config(conn, TLS_CLUSTER)
    if protected is None and tls is None:
        # Neither setting observable: nothing to report, and remember that.
        _cluster_bus_cache[conn] = None
        return None

    state = _classify_cluster_bus(protected, tls)
    observation: Dict[str, Any] = {
        CLUSTER_BUS_PROTECTED_MODE: protected,
        TLS_CLUSTER: tls,
        "state": state,
    }
    _cluster_bus_cache[conn] = observation

    message = _CLUSTER_BUS_MESSAGES.get(state)
    if message is not None:
        warnings.warn(
            f"{message} To suppress: "
            "warnings.filterwarnings('ignore', message='.*cluster-bus-port"
            "-protected-mode.*')",
            UserWarning,
            stacklevel=3,
        )
    return observation


async def check_for_command(conn, cmd):
    cache_for_conn = _command_cache.setdefault(conn, {})
    if cmd in cache_for_conn:
        return cache_for_conn[cmd]
    try:
        cmd_info = await conn.execute_command("command", "info", cmd)
        result = all(cmd_info)
    except AuthenticationError:
        result = False
    cache_for_conn[cmd] = result
    return result


async def has_redis_json(conn=None):
    if conn is None:
        conn = get_redis_connection()
    command_exists = await check_for_command(conn, "json.set")
    return command_exists


async def has_redisearch(conn=None):
    if conn is None:
        conn = get_redis_connection()
    command_exists = await check_for_command(conn, "ft.search")
    return command_exists
