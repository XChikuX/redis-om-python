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
from typing import Any, Callable, Dict, List, Optional

from .connections import _build_connection
from .util import ASYNC_MODE

RegistryProvider = Callable[[], Any]


class PoolConfig:
    """Connection settings for one named pool.

    ``url`` and every extra keyword are forwarded to
    ``get_redis_connection()``. When ``url`` is omitted, ``REDIS_OM_URL``
    applies.
    """

    def __init__(
        self,
        url: Optional[str] = None,
        *,
        owned: bool = True,
        close_on_exit: Optional[bool] = None,
        client_name: Optional[str] = None,
        **kwargs: Any,
    ) -> None:
        self.url = url
        self.owned = owned
        self.close_on_exit = close_on_exit
        self.client_name = client_name
        self.kwargs = dict(kwargs)

    @classmethod
    def command(cls, url: Optional[str] = None, **overrides: Any) -> "PoolConfig":
        """Preset for request-path commands: short timeouts, bounded retry."""
        from redis.backoff import ExponentialWithJitterBackoff
        from redis.retry import Retry

        settings: Dict[str, Any] = {
            "socket_connect_timeout": 1.0,
            "socket_timeout": 2.0,
            "health_check_interval": 30,
            "retry": Retry(ExponentialWithJitterBackoff(cap=0.2, base=0.01), 3),
        }
        settings.update(overrides)
        return cls(url, **settings)

    @classmethod
    def blocking(cls, url: Optional[str] = None, **overrides: Any) -> "PoolConfig":
        """Preset for blocking consumers (``XREADGROUP ... BLOCK``).

        No socket timeout, so a long ``BLOCK`` is never cut short. Give it a
        dedicated ``max_connections`` so consumers cannot starve other pools.
        """
        settings: Dict[str, Any] = {"socket_timeout": None}
        settings.update(overrides)
        return cls(url, **settings)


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
    ) -> None:
        self.app_name = app_name
        self.otel = otel
        self.ping_on_startup = ping_on_startup
        self.run_migrations = run_migrations
        self.migration_module = migration_module
        self.strict = strict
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
        ``close_on_exit=True`` is given.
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

    def bind(self, alias: str) -> RegistryProvider:
        """Return a zero-argument provider for ``Meta.database``."""

        def provider() -> Any:
            return self._resolve(alias)

        provider._om_registry_provider = True  # type: ignore[attr-defined]
        return provider

    def client(self, alias: str = "default") -> Any:
        """Resolve an alias to a live client."""
        return self._resolve(alias)

    async def startup(self) -> None:
        """Activate the registry and prepare every pool."""
        with self._lock:
            self._state = "started"
        _activate(self)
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

    async def shutdown(self) -> None:
        """Close owned pools. Safe to call more than once."""
        await self.reset_connections()
        with self._lock:
            self._state = "shutdown"
        if self._otel_owner:
            from .observability import disable_observability

            disable_observability()
            self._otel_owner = False
        _deactivate(self)

    async def reset_connections(self) -> None:
        """Close owned pools and forget every built client.

        Borrowed clients stay registered. Call this when the event loop or
        process changes and you own the pools.
        """
        stale: list = []
        with self._lock:
            for entry in self._entries.values():
                if entry.client is None:
                    continue
                if entry.close_on_exit:
                    stale.append(entry.client)
                entry.client = None
                entry.pid = None
                entry.loop = None
        for client in stale:
            await aclose_client(client)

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
            if entry.borrowed and not entry.owned:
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
            return entry.client
        assert entry.config is not None
        kwargs = dict(entry.config.kwargs)
        name = entry.config.client_name or f"{self.app_name}:{entry.alias}"
        kwargs.setdefault("client_name", name)
        return _build_connection(url=entry.config.url, **kwargs)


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


def deactivate(lifecycle: "RedisLifecycle") -> None:
    _deactivate(lifecycle)


def get_active() -> Optional["RedisLifecycle"]:
    return _active


def resolve_alias(alias: str) -> Any:
    """Resolve a string ``Meta.database`` alias through the active lifecycle."""
    active = _active
    if active is None:
        raise _error(
            f"Meta.database = '{alias}' needs an active RedisLifecycle. Call "
            "await lifecycle.startup() first."
        )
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


__all__ = [
    "PoolConfig",
    "RedisLifecycle",
    "activate",
    "client",
    "deactivate",
    "get_active",
    "reset_connections",
    "resolve_alias",
]
