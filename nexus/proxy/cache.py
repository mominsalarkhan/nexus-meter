"""Small in-process caches for the proxy hot path.

Keys, policies and budgets change rarely but were read from Postgres on every
call. They are now cached for a few seconds.

Every admin change bumps a version number in Redis. The proxy reads it with
each call, in the same round trip as the rate limit, and drops its cache when
the number changes. So a revoked key stops working on the next call in every
worker. If Redis is down, the cache expires on its own after NEXUS_CACHE_TTL.
"""
import asyncio
import logging
import time
from collections.abc import Awaitable, Callable
from typing import Any

from nexus.config import get_settings
from nexus.spend.counters import bump_config_version

logger = logging.getLogger("nexus.cache")


class TTLCache:
    def __init__(self, ttl: float, max_entries: int = 10_000):
        self.ttl = ttl
        self.max_entries = max_entries
        self._data: dict[Any, tuple[float, Any]] = {}
        self._locks: dict[Any, asyncio.Lock] = {}
        self._generation = 0

    def _fresh(self, key):
        hit = self._data.get(key)
        return hit if hit and hit[0] > time.monotonic() else None

    async def get(self, key, load: Callable[[], Awaitable[Any]]):
        """Return the cached value, or load it once even if many callers miss
        at the same moment. None is never cached."""
        hit = self._fresh(key)
        if hit:
            return hit[1]
        lock = self._locks.setdefault(key, asyncio.Lock())
        try:
            async with lock:
                hit = self._fresh(key)
                if hit:
                    return hit[1]
                generation = self._generation
                value = await load()
                # If clear() ran while loading, this value may already be stale.
                if value is not None and generation == self._generation:
                    if len(self._data) >= self.max_entries:
                        self._data.clear()
                    self._data[key] = (time.monotonic() + self.ttl, value)
                return value
        finally:
            if not lock.locked():
                self._locks.pop(key, None)

    def clear(self) -> None:
        self._generation += 1
        self._data.clear()


_ttl = get_settings().cache_ttl_seconds
identities = TTLCache(_ttl)
policies = TTLCache(_ttl)
budgets = TTLCache(_ttl)


_version: str | None = None


def clear_all() -> None:
    for cache in (identities, policies, budgets):
        cache.clear()


def sync(version: str) -> bool:
    """Compare with the shared version. Returns True if the caches were
    cleared, which means the caller must look its data up again."""
    global _version
    if version == _version:
        return False
    _version = version
    clear_all()
    return True


async def config_changed() -> None:
    """Call after any admin change to keys, policies or budgets."""
    clear_all()
    try:
        await bump_config_version()
    except Exception:
        logger.warning("could not tell other workers about the change, they "
                       "will pick it up when their cache expires", exc_info=True)
