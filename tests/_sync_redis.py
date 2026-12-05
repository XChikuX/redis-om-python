import os
from functools import lru_cache

from redis import Redis, RedisCluster
from redis.exceptions import AuthenticationError


def get_sync_redis_connection(url=None):
    kwargs = {"decode_responses": True}
    url = url or os.environ.get("REDIS_OM_URL")
    cluster = "cluster=true" in str(url).lower()

    if cluster:
        if url:
            return RedisCluster.from_url(url, **kwargs)
        return RedisCluster(**kwargs)

    if url:
        return Redis.from_url(url, **kwargs)
    return Redis(**kwargs)


@lru_cache(maxsize=16)
def has_command(cmd, url=None):
    conn = get_sync_redis_connection(url)
    try:
        result = conn.execute_command("command", "info", cmd)
        # redis-py 7.4.1 crashes with TypeError when command info returns nil
        # (command not available / no modules loaded) as it tries to subscript None
        return bool(result and all(result))
    except (AuthenticationError, ConnectionError, OSError, TypeError):
        return False


def has_redis_json():
    return has_command("json.set", os.environ.get("REDIS_OM_URL"))


@lru_cache(maxsize=4)
def is_valkey_server(url=None) -> bool:
    """True when the suite's server is Valkey (detected via ``INFO server``)."""
    url = url or os.environ.get("REDIS_OM_URL")
    try:
        conn = get_sync_redis_connection(url)
        try:
            info = conn.info("server")
        finally:
            conn.close()
    except Exception:
        return False
    return "valkey_version" in info


def has_redisearch():
    if has_redis_json():
        return True
    return has_command("ft.search", os.environ.get("REDIS_OM_URL"))


def cluster_required() -> bool:
    """True when a missing cluster must abort the run instead of skipping.

    ``make test_cluster`` sets ``REDIS_OM_CLUSTER_REQUIRED=1`` so an
    unreachable cluster fails the run; without it every live-cluster test
    reports a green skip.
    """
    return os.environ.get("REDIS_OM_CLUSTER_REQUIRED") == "1"
