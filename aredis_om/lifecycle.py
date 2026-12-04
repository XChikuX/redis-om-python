"""Opt-in connection registry and lifecycle manager.

``RedisLifecycle`` holds named connection pools, resolves them lazily for
``Meta.database``, and closes the ones it owns on shutdown. Clients passed
in from the host application are borrowed by default and are never closed.

Usage::

    lifecycle = RedisLifecycle(
        app_name="checkout-api",
        pools={"default": PoolConfig(url="redis://localhost:6379")},
    )

    class Order(HashModel):
        class Meta:
            database = lifecycle.bind("default")

    async with lifecycle:
        ...
"""

import asyncio
import os
import threading
import warnings
from dataclasses import dataclass
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple, Union

from redis.backoff import ExponentialWithJitterBackoff, NoBackoff
from redis.connection import to_bool
from redis.exceptions import (
    BusyLoadingError,
    ClusterDownError,
    ConnectionError as RedisConnectionError,
    TimeoutError as RedisTimeoutError,
)
from redis.retry import Retry

from .connections import _build_connection, _strip_cluster_param
from .util import ASYNC_MODE

RegistryProvider = Callable[[], Any]


class RetryMode(str, Enum):
    """Which failures a ``RetryPolicy`` is allowed to replay."""

    NONE = "none"
    # Safe default for mutations (HSET, JSON.SET, XADD, INCR): replays
    # dropped connects and server-side loading/cluster-down states only.
    CONNECT_ONLY = "connect_only"
    # Read-only replicas or strictly idempotent workloads: also replays
    # socket read timeouts, which may already have been applied server-side.
    IDEMPOTENT = "idempotent"


@dataclass(frozen=True)
class RetryPolicy:
    """Declarative description of redis-py's ``Retry`` for a pool.

    ``CONNECT_ONLY`` never replays a command after a socket read timeout,
    because the server may already have applied it. A connection that never
    established, a server answering ``LOADING``, and a cluster reporting
    ``CLUSTERDOWN`` all guarantee the command was not run, so they are safe.
    """

    mode: RetryMode = RetryMode.CONNECT_ONLY
    retries: int = 3
    base_delay: float = 0.05
    max_delay: float = 1.0
    custom_retry: Optional[Any] = None

    def to_redis_retry(self) -> Retry:
        """Build the ``redis.retry.Retry`` handed to the client."""
        if self.custom_retry is not None:
            return self.custom_retry
        if self.mode is RetryMode.NONE or self.retries <= 0:
            return Retry(NoBackoff(), 0, supported_errors=())
        errors: List[type] = [
            RedisConnectionError,
            BusyLoadingError,
            ClusterDownError,
        ]
        if self.mode is RetryMode.IDEMPOTENT:
            errors.append(RedisTimeoutError)
        backoff = ExponentialWithJitterBackoff(base=self.base_delay, cap=self.max_delay)
        return Retry(
            backoff=backoff, retries=self.retries, supported_errors=tuple(errors)
        )


# Settings that map one-to-one onto a ``get_redis_connection()`` keyword.
_TYPED_SETTING_FIELDS = frozenset(
    {
        "max_connections",
        "socket_connect_timeout",
        "socket_timeout",
        "socket_keepalive",
        "health_check_interval",
        "decode_responses",
    }
)


@dataclass(frozen=True, init=False)
class PoolConfig:
    """Connection settings for one named pool.

    ``url`` and every extra keyword are forwarded to ``get_redis_connection()``.
    When ``url`` is omitted, ``REDIS_OM_URL`` applies.

    Typed settings default to ``None``, which leaves redis-py's own default
    untouched. Unknown keywords are kept in ``extra_kwargs``. A keyword given
    as a typed setting always wins over the same key in ``extra_kwargs``.
    """

    url: Optional[str]
    owned: bool
    close_on_exit: Optional[bool]
    client_name: Optional[str]
    max_connections: Optional[int]
    socket_connect_timeout: Optional[float]
    socket_timeout: Optional[float]
    socket_keepalive: Optional[bool]
    health_check_interval: Optional[int]
    decode_responses: Optional[bool]
    startup_nodes: Optional[Tuple[Any, ...]]
    mode: str
    retry: Optional[Union[RetryPolicy, Retry]]
    extra_kwargs: Dict[str, Any]

    def __init__(
        self,
        url: Optional[str] = None,
        *,
        owned: bool = True,
        close_on_exit: Optional[bool] = None,
        client_name: Optional[str] = None,
        max_connections: Optional[int] = None,
        socket_connect_timeout: Optional[float] = None,
        socket_timeout: Optional[float] = None,
        socket_keepalive: Optional[bool] = None,
        health_check_interval: Optional[int] = None,
        decode_responses: Optional[bool] = None,
        startup_nodes: Optional[Sequence[Any]] = None,
        mode: str = "auto",
        retry: Optional[Union[RetryPolicy, Retry]] = None,
        extra_kwargs: Optional[Dict[str, Any]] = None,
        **kwargs: Any,
    ) -> None:
        if url is not None and startup_nodes is not None:
            raise ValueError("Specify either 'url' or 'startup_nodes', not both.")
        if mode not in ("auto", "standalone", "cluster"):
            raise ValueError(
                f"Unknown mode {mode!r}. Use 'auto', 'standalone' or 'cluster'."
            )
        settings = dict(kwargs)
        settings.update(extra_kwargs or {})
        for name in _TYPED_SETTING_FIELDS:
            value = locals()[name]
            if value is not None:
                # Passed as the named parameter: it wins over any stray copy.
                settings.pop(name, None)
            object.__setattr__(self, name, value)
        object.__setattr__(self, "url", url)
        object.__setattr__(self, "owned", owned)
        object.__setattr__(self, "close_on_exit", close_on_exit)
        object.__setattr__(self, "client_name", client_name)
        object.__setattr__(
            self,
            "startup_nodes",
            tuple(startup_nodes) if startup_nodes is not None else None,
        )
        object.__setattr__(self, "mode", mode)
        object.__setattr__(self, "retry", retry)
        object.__setattr__(self, "extra_kwargs", settings)

    @property
    def kwargs(self) -> Dict[str, Any]:
        """Every non-URL keyword the pool forwards to ``get_redis_connection()``.

        Compatibility alias for the pre-0.15 single ``kwargs`` dict. It is a
        fresh mapping on every access, so it cannot be used to mutate the
        config.
        """
        return self.connection_kwargs()

    @classmethod
    def command(cls, url: Optional[str] = None, **overrides: Any) -> "PoolConfig":
        """Preset for request-path commands: short timeouts, bounded retry.

        The retry never replays a command after a read timeout, so a mutation
        cannot be applied twice. Opt into ``RetryMode.IDEMPOTENT`` for
        read-only or idempotent workloads.
        """
        settings: Dict[str, Any] = {
            "socket_connect_timeout": 1.0,
            "socket_timeout": 2.0,
            "health_check_interval": 30,
            "retry": RetryPolicy(retries=3, base_delay=0.01, max_delay=0.2),
        }
        settings.update(overrides)
        return cls(url, **settings)

    @classmethod
    def blocking(cls, url: Optional[str] = None, **overrides: Any) -> "PoolConfig":
        """Preset for blocking consumers (``XREADGROUP ... BLOCK``).

        No socket timeout, so a long ``BLOCK`` is never cut short. Give it a
        dedicated ``max_connections`` so consumers cannot starve other pools.

        The ``None`` is forwarded to redis-py explicitly: an unset
        ``socket_timeout`` would leave RedisCluster's 5s default in place.
        """
        settings: Dict[str, Any] = dict(overrides)
        extra = dict(settings.pop("extra_kwargs", None) or {})
        if "socket_timeout" not in settings:
            extra.setdefault("socket_timeout", None)
        settings["extra_kwargs"] = extra
        return cls(url, **settings)

    def connection_kwargs(self) -> Dict[str, Any]:
        """The keyword arguments, other than ``url``, for the pool's client."""
        kwargs: Dict[str, Any] = dict(self.extra_kwargs)
        for name in _TYPED_SETTING_FIELDS:
            value = getattr(self, name)
            if value is not None:
                kwargs[name] = value
        if self.retry is not None:
            kwargs["retry"] = (
                self.retry.to_redis_retry()
                if isinstance(self.retry, RetryPolicy)
                else self.retry
            )
        if self.startup_nodes is not None:
            kwargs["startup_nodes"] = list(self.startup_nodes)
        elif self.mode == "cluster":
            kwargs["cluster"] = True
        elif self.mode == "standalone":
            kwargs["cluster"] = False
        return kwargs

    @property
    def is_cluster(self) -> bool:
        """Whether the pool builds a ``RedisCluster`` client."""
        if self.mode == "cluster" or self.startup_nodes is not None:
            return True
        if self.mode == "standalone":
            return False
        return (
            "cluster=true" in (self.url or os.environ.get("REDIS_OM_URL") or "").lower()
        )

    def decodes(self) -> Optional[bool]:
        """Whether responses are decoded to ``str``, when it can be known."""
        if self.decode_responses is not None:
            return self.decode_responses
        extra = self.extra_kwargs.get("decode_responses")
        if extra is not None:
            return bool(extra)
        return True if self.url is None or "decode_responses" not in self.url else None


class _Entry:
    __slots__ = (
        "alias",
        "config",
        "client",
        "owned",
        "close_on_exit",
        "pid",
        "loop",
        "borrowed",
    )

    def __init__(
        self,
        alias: str,
        *,
        config: Optional[PoolConfig],
        client: Optional[Any],
        owned: bool,
        close_on_exit: bool,
        borrowed: bool,
    ) -> None:
        self.alias = alias
        self.config = config
        self.client = client
        self.owned = owned
        self.close_on_exit = close_on_exit
        self.borrowed = borrowed
        self.pid: Optional[int] = None
        self.loop: Optional[Any] = None


def _current_loop() -> Optional[Any]:
    if not ASYNC_MODE:
        return None
    try:
        return asyncio.get_running_loop()
    except RuntimeError:
        return None


def _standalone_connections(pool: Any) -> List[Any]:
    if pool is None:
        return []
    return list(getattr(pool, "_available_connections", ())) + list(
        getattr(pool, "_in_use_connections", ())
    )


def _cluster_connections(client: Any) -> List[Any]:
    manager = getattr(client, "nodes_manager", None)
    nodes = getattr(manager, "nodes_cache", None) or {}
    return [c for node in nodes.values() for c in getattr(node, "_connections", ())]


def _live_socket(connection: Any) -> bool:
    """True when ``connection`` holds an open socket."""
    if not getattr(connection, "is_connected", True):
        return False
    if getattr(connection, "_sock", None) is not None:
        return True
    writer = getattr(connection, "_writer", None)
    return writer is not None and not writer.is_closing()


def _pool_has_connections(client: Any) -> bool:
    """True when the client holds at least one open socket."""
    pool = getattr(client, "connection_pool", None)
    connections = (
        _standalone_connections(pool)
        if pool is not None
        else _cluster_connections(client)
    )
    return any(_live_socket(c) for c in connections)


def _close_sockets(client: Any) -> None:
    """Best-effort socket close for clients whose loop is gone.

    Asyncio does not let callers close a transport's socket from outside
    its loop, so async sockets are left for the interpreter to reclaim.
    Sync clients are closed here.
    """
    if ASYNC_MODE:
        return
    pool = getattr(client, "connection_pool", None)
    connections = (
        _standalone_connections(pool)
        if pool is not None
        else _cluster_connections(client)
    )
    for connection in connections:
        sock = getattr(connection, "_sock", None)
        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass


async def aclose_client(client: Any) -> None:
    """Close an async client. The sync mirror calls ``client.close()``."""
    await client.aclose()


def _retire(client: Any, loop: Optional[Any]) -> None:
    """Release a stale owned client. Never raises."""
    if not _pool_has_connections(client):
        return
    if not ASYNC_MODE:
        _close_sockets(client)
        return
    if loop is not None and not loop.is_closed():
        loop.create_task(aclose_client(client))
        return
    warnings.warn(
        "An owned Redis pool could not be closed because its event loop "
        "is gone. Call await lifecycle.reset_connections() before the "
        "loop ends to avoid leaking connections.",
        ResourceWarning,
        stacklevel=2,
    )


def _client_decodes(client: Any) -> Optional[bool]:
    """Whether an existing client decodes responses, when it can be known."""
    getter = getattr(client, "get_connection_kwargs", None)
    if callable(getter):
        try:
            value = to_bool(getter().get("decode_responses"))
        except Exception:
            return None
        if value is not None:
            return value
    return None


class RedisLifecycle:
    """Named pool registry with deterministic teardown.

    Args:
        app_name: Prefix for ``client_name`` on pools it creates.
        pools: Mapping of alias to ``PoolConfig`` or an existing client.
        otel: Call ``enable_observability()`` at startup.
        ping_on_startup: Ping every pool during ``startup()``.
        run_migrations: Run ``Migrator`` at startup. Off by default so that
            replicas in a rolling deploy do not race on schema changes.
        migration_module: Module passed to ``Migrator``.
        strict: Warn once when ``get_redis_connection()`` creates an
            untracked pool while this lifecycle is active.
        require_decoded: Refuse to hand a ``decode_responses=False`` pool to
            a model. Models parse ``str`` replies; undecoded bytes surface
            as confusing failures deep inside a query.
    """

    def __init__(
        self,
        app_name: str = "pyredis-om",
        *,
        pools: Optional[Dict[str, Any]] = None,
        otel: bool = False,
        ping_on_startup: bool = False,
        run_migrations: bool = False,
        migration_module: Optional[str] = None,
        strict: bool = False,
        require_decoded: bool = False,
    ) -> None:
        self.app_name = app_name
        self.otel = otel
        self.ping_on_startup = ping_on_startup
        self.run_migrations = run_migrations
        self.migration_module = migration_module
        self.strict = strict
        self.require_decoded = require_decoded
        self._entries: Dict[str, _Entry] = {}
        self._lock = threading.RLock()
        self._state = "new"
        self._otel_owner = False
        for alias, value in (pools or {}).items():
            self.register(alias, value)

    def register(
        self,
        alias: str,
        target: Any,
        *,
        owned: Optional[bool] = None,
        close_on_exit: Optional[bool] = None,
    ) -> None:
        """Register a ``PoolConfig`` (owned) or an existing client (borrowed).

        A passed-in client is never closed on shutdown unless
        ``close_on_exit=True`` is given. ``owned=True`` on a passed-in client
        only grants permission to close it; the lifecycle cannot rebuild a
        client it did not configure, so such a client still raises when it
        goes stale with open sockets.
        """
        if isinstance(target, PoolConfig):
            is_owned = target.owned if owned is None else owned
            config_close = (
                is_owned if target.close_on_exit is None else target.close_on_exit
            )
            entry = _Entry(
                alias,
                config=target,
                client=None,
                owned=is_owned,
                close_on_exit=config_close,
                borrowed=False,
            )
        else:
            is_owned = False if owned is None else owned
            should_close = is_owned if close_on_exit is None else close_on_exit
            entry = _Entry(
                alias,
                config=None,
                client=target,
                owned=is_owned,
                close_on_exit=should_close,
                borrowed=True,
            )
        if close_on_exit is not None:
            entry.close_on_exit = close_on_exit
        with self._lock:
            old = self._entries.get(alias)
            self._entries[alias] = entry
        if old is not None and old.client is not None and old.close_on_exit:
            _retire(old.client, old.loop)

    def bind(
        self, alias: str, *, require_decoded: Optional[bool] = None
    ) -> RegistryProvider:
        """Return a zero-argument provider for ``Meta.database``.

        ``require_decoded`` defaults to the lifecycle's own setting. When on,
        a pool known to answer with raw bytes raises ``ValueError`` here, at
        class-definition time, rather than from inside the first query.
        """
        need = self.require_decoded if require_decoded is None else require_decoded
        if need:
            self._require_decoded(alias)

        def provider() -> Any:
            if need:
                self._require_decoded(alias)
            return self._resolve(alias)

        provider._om_registry_provider = True  # type: ignore[attr-defined]
        return provider

    def _require_decoded(self, alias: str) -> None:
        """Raise when ``alias`` is known to answer with raw bytes."""
        entry = self._entries.get(alias)
        if entry is None:
            return
        if entry.config is not None:
            decoded = entry.config.decodes()
        else:
            decoded = _client_decodes(entry.client)
        if decoded is False:
            raise ValueError(
                f"Pool '{alias}' has decode_responses=False; pyredis-om models "
                "need decode_responses=True. Use lifecycle.client() for raw "
                "bytes, or require_decoded=False to bypass this check."
            )

    def client(self, alias: str = "default") -> Any:
        """Resolve an alias to a live client."""
        return self._resolve(alias)

    async def startup(self) -> None:
        """Activate the registry and prepare every pool.

        If any pool fails to build or answer its startup ping, every pool
        opened so far is closed again and the registry is deactivated.
        """
        with self._lock:
            self._state = "started"
        _activate(self)
        try:
            for alias in list(self._entries):
                client = self._resolve(alias)
                if self.ping_on_startup:
                    await client.ping()
            if self.otel:
                from .observability import enable_observability

                already_enabled = _otel_is_enabled()
                enable_observability()
                self._otel_owner = not already_enabled
            if self.run_migrations:
                from .model.migrations.migrator import Migrator

                await Migrator(module=self.migration_module).run()
        except BaseException:
            await self.shutdown()
            raise

    async def shutdown(self) -> None:
        """Close owned pools. Safe to call more than once.

        Every owned pool is closed even if one of them fails, and the first
        failure is re-raised once the rest are done.
        """
        try:
            await self.reset_connections()
        finally:
            with self._lock:
                self._state = "shutdown"
            if self._otel_owner:
                from .observability import disable_observability

                disable_observability()
                self._otel_owner = False
            _deactivate(self)

    async def reset_connections(self) -> None:
        """Close owned pools and forget every built client.

        Borrowed clients stay registered unless ``close_on_exit`` closed
        them; a closed borrowed client must be registered again before use.
        Call this when the event loop or process changes and you own the
        pools.
        """
        stale: list = []
        with self._lock:
            for entry in self._entries.values():
                if entry.client is None:
                    continue
                if entry.borrowed and not entry.close_on_exit:
                    continue
                if entry.close_on_exit:
                    stale.append(entry.client)
                entry.client = None
                entry.pid = None
                entry.loop = None
        first_error: Optional[BaseException] = None
        for client in stale:
            try:
                await aclose_client(client)
            except Exception as error:
                if first_error is None:
                    first_error = error
        if first_error is not None:
            raise first_error

    async def __aenter__(self) -> "RedisLifecycle":
        await self.startup()
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self.shutdown()

    def _resolve(self, alias: str) -> Any:
        with self._lock:
            if self._state == "shutdown":
                raise _error(
                    f"RedisLifecycle is shut down; call startup() before using "
                    f"the '{alias}' pool."
                )
            entry = self._entries.get(alias)
            if entry is None:
                raise _error(
                    f"No pool registered under '{alias}'. Registered: "
                    f"{sorted(self._entries) or 'none'}."
                )
            loop = _current_loop()
            if entry.client is None:
                entry.client = self._build(entry, loop)
                entry.pid = os.getpid()
                entry.loop = loop
                return entry.client
            pid = os.getpid()
            stale = entry.pid is not None and entry.pid != pid
            loop_changed = (
                loop is not None and entry.loop is not None and entry.loop is not loop
            )
            if not stale and not loop_changed:
                if entry.pid is None:
                    entry.pid = pid
                if entry.loop is None:
                    entry.loop = loop
                return entry.client
            if not _pool_has_connections(entry.client):
                entry.pid = pid
                entry.loop = loop
                return entry.client
            if entry.borrowed:
                change = "a fork" if stale else "an event-loop change"
                raise _error(
                    f"The '{alias}' client was created by your application and "
                    f"cannot be reused after {change}. Register a fresh client "
                    f"with lifecycle.register('{alias}', client)."
                )
            _retire(entry.client, entry.loop)
            entry.client = self._build(entry, loop)
            entry.pid = pid
            entry.loop = loop
            return entry.client

    def _build(self, entry: _Entry, loop: Optional[Any]) -> Any:
        if entry.borrowed:
            raise _error(
                f"The borrowed '{entry.alias}' client was closed; register a "
                f"fresh client with lifecycle.register('{entry.alias}', client)."
            )
        assert entry.config is not None
        config = entry.config
        kwargs = config.connection_kwargs()
        name = config.client_name or f"{self.app_name}:{entry.alias}"
        kwargs.setdefault("client_name", name)
        if config.startup_nodes is not None:
            return _build_connection(**kwargs)
        if config.mode == "standalone":
            # Standalone is explicit: drop a cluster switch the URL carries.
            url = _strip_cluster_param(
                config.url or os.environ.get("REDIS_OM_URL") or ""
            )
            return _build_connection(url=url, **kwargs)
        return _build_connection(url=config.url, **kwargs)


_active: Optional["RedisLifecycle"] = None
_active_lock = threading.RLock()


def _error(message: str) -> Exception:
    from .model.model import RedisModelError

    return RedisModelError(message)


def _otel_is_enabled() -> bool:
    try:
        from redis.observability import get_observability_instance

        return bool(get_observability_instance().is_enabled())
    except Exception:
        return False


def _activate(lifecycle: "RedisLifecycle") -> None:
    from . import connections

    global _active
    with _active_lock:
        _active = lifecycle
        connections._strict_hook = _warn_untracked if lifecycle.strict else None


def _deactivate(lifecycle: "RedisLifecycle") -> None:
    from . import connections

    global _active
    with _active_lock:
        if _active is lifecycle:
            _active = None
            connections._strict_hook = None


_untracked_warned = False


def _warn_untracked() -> None:
    global _untracked_warned
    if not _untracked_warned:
        _untracked_warned = True
        import warnings

        warnings.warn(
            "get_redis_connection() created an untracked pool while a strict "
            "RedisLifecycle is active. Register the pool with the lifecycle "
            "or use lifecycle.bind(alias).",
            UserWarning,
            stacklevel=3,
        )


def activate(lifecycle: "RedisLifecycle") -> None:
    """Make ``lifecycle`` the registry that string aliases resolve against."""
    _activate(lifecycle)


def deactivate(lifecycle: RedisLifecycle) -> None:
    """Stop ``lifecycle`` from resolving string aliases."""
    _deactivate(lifecycle)


def get_active() -> Optional["RedisLifecycle"]:
    """Return the registry that string aliases resolve against, if any."""
    return _active


def resolve_alias(alias: str) -> Any:
    """Resolve a string ``Meta.database`` alias through the active lifecycle."""
    active = _active
    if active is None:
        raise _error(
            f"Meta.database = '{alias}' needs an active RedisLifecycle. Call "
            "await lifecycle.startup() first."
        )
    if active.require_decoded:
        active._require_decoded(alias)
    return active._resolve(alias)


async def reset_connections() -> None:
    """Reset the active lifecycle's owned pools. No-op when none is active."""
    if _active is not None:
        await _active.reset_connections()


def client(alias: str = "default") -> Any:
    """Resolve ``alias`` through the active lifecycle."""
    active = _active
    if active is None:
        raise _error("No active RedisLifecycle. Call await lifecycle.startup().")
    return active._resolve(alias)
