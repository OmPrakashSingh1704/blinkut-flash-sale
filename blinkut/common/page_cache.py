"""Where catalog pages live in Redis, shared by the catalog (which fills the cache)
and the gateway (which serves fresh hits without calling the catalog).

Each store has a version number that every page key includes; any stock change
bumps it, retiring all of that store's pages at once.
"""

from .redisx import redis
from .singleton import Singleton

# Reads the store's version and the page for it in one round trip.
READ_FRESH = """
local version = redis.call('GET', KEYS[1]) or '0'
return {version, redis.call('GET', ARGV[1] .. version .. ARGV[2])}
"""


class PageCacheKeys(metaclass=Singleton):
    """The key scheme, in one place."""

    PAGE_PREFIX = "catalog:page:"

    @staticmethod
    def version(store_id: str) -> str:
        return f"catalog:ver:{store_id}"

    @staticmethod
    def page_id(store_id: str, limit: int, cursor: str | None) -> str:
        return f"{store_id}:{limit}:{cursor or ''}"

    def fresh(self, version: str, page_id: str) -> str:
        return f"{self.PAGE_PREFIX}{version}:{page_id}"

    @staticmethod
    def stale(page_id: str) -> str:
        return f"catalog:stale:{page_id}"

    @staticmethod
    def lock(fresh_key: str) -> str:
        return f"catalog:lock:{fresh_key}"


class PageCacheReader(metaclass=Singleton):
    """One-round-trip read of the current page. Raises if Redis is unavailable."""

    def __init__(self) -> None:
        self.keys = PageCacheKeys()

    async def read_fresh(self, store_id: str, limit: int, cursor: str | None) -> tuple[str, str, str | None]:
        """Returns (fresh_key, page_id, body or None)."""
        page_id = self.keys.page_id(store_id, limit, cursor)
        version, body = await redis.client.eval(READ_FRESH, 1, self.keys.version(store_id),
                                                self.keys.PAGE_PREFIX, ":" + page_id)
        return self.keys.fresh(version, page_id), page_id, body


page_cache_keys = PageCacheKeys()
page_cache_reader = PageCacheReader()
