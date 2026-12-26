"""Catalog business logic: the read side (CQRS). Built only from inventory events,
and never calls inventory, so it stays up when inventory is slow or down."""

import asyncio
from collections.abc import Awaitable, Callable

import asyncpg
from redis.exceptions import RedisError

from ..common.config import settings
from ..common.consumer import StreamConsumer
from ..common.db import db
from ..common.events import INVENTORY_STREAM
from ..common.http import HttpError
from ..common.ids import uuid7
from ..common.jitter import jitter
from ..common.page_cache import page_cache_keys as keys, page_cache_reader
from ..common.redisx import redis
from ..common.singleflight import SingleFlight
from ..common.singleton import Singleton
from .live import live_board
from .repository import catalog_repository as repo
from .schemas import Product, ProductPage, ProductUpsert, StockChanged

STOCK_EVENTS = ("inventory.stock_set", "inventory.reserved", "inventory.released")


class CatalogCache(metaclass=Singleton):
    """Page cache in Redis, protected against stampedes.

    Each store has a version number in every page key; bumping it on a stock change
    retires all of that store's pages at once. During a flash sale that happens
    constantly, so a miss must not send every waiting request to Postgres:

    1. Single-flight: concurrent misses in this process share one database query.
    2. Rebuild lock: across instances, only the holder of a short Redis lock rebuilds.
    3. Stale-while-revalidate: everyone else is served the last good copy of the page.
    4. TTL jitter, so pages filled together don't all expire together.

    Best effort throughout: if Redis is down, reads go to Postgres (still single-flighted).
    """

    LOCK_MS = 2_000
    STALE_TTL_S = 60
    WAIT_STEPS = 8
    WAIT_STEP_S = 0.025

    def __init__(self) -> None:
        self._flight = SingleFlight()

    async def get_or_load(self, store_id: str, limit: int, cursor: str | None,
                          loader: Callable[[], Awaitable[str]]) -> tuple[str, str]:
        """Returns the page body and where it came from: HIT, STALE or MISS."""
        try:
            fresh_key, page_id, cached = await page_cache_reader.read_fresh(store_id, limit, cursor)
            if cached:
                return cached, "HIT"
        except Exception:
            return await self._flight.do(keys.page_id(store_id, limit, cursor), loader), "MISS"
        return await self._flight.do(fresh_key, lambda: self._rebuild(fresh_key, page_id, loader))

    async def _rebuild(self, fresh_key: str, page_id: str, loader) -> tuple[str, str]:
        stale_key, lock_key = keys.stale(page_id), keys.lock(fresh_key)
        token = uuid7().hex
        try:
            locked = await redis.client.set(lock_key, token, nx=True, px=self.LOCK_MS)
        except Exception:
            locked = True  # Redis flaky: just load
        if not locked:
            stale = await self._get(stale_key)
            if stale:
                return stale, "STALE"
            # Nothing stale yet (first load ever): wait briefly for the lock holder.
            for _ in range(self.WAIT_STEPS):
                await asyncio.sleep(self.WAIT_STEP_S)
                ready = await self._get(fresh_key)
                if ready:
                    return ready, "HIT"
        try:
            body = await loader()
            pipe = redis.client.pipeline(transaction=False)
            pipe.set(fresh_key, body, px=jitter(settings.catalog_cache_ttl_ms))
            pipe.set(stale_key, body, ex=jitter(self.STALE_TTL_S))  # 48-72 s: always outlives the fresh copy
            await pipe.execute()
        except (ConnectionError, TimeoutError, RedisError):
            pass  # serve what we loaded even if we couldn't cache it
        finally:
            if locked:
                await self._unlock(lock_key, token)
        return body, "MISS"

    async def _get(self, key: str) -> str | None:
        try:
            return await redis.client.get(key)
        except Exception:
            return None

    async def _unlock(self, key: str, token: str) -> None:
        try:  # delete only our own lock, never one taken over after expiry
            await redis.client.eval(
                "if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end return 0",
                1, key, token)
        except Exception:
            pass

    async def invalidate(self, store_id: str) -> None:
        try:
            await redis.client.incr(keys.version(store_id))
        except Exception:
            pass  # the page TTL (CATALOG_CACHE_TTL_MS) bounds staleness

    async def invalidate_all(self) -> None:
        try:
            async for key in redis.client.scan_iter(keys.version("*")):
                await redis.client.incr(key)
        except Exception:
            pass


class CatalogService(metaclass=Singleton):
    def __init__(self) -> None:
        self.cache = CatalogCache()

    async def list_products(self, store_id: str, limit: int, cursor: str | None) -> tuple[str, str]:
        """Returns the page as JSON and its cache status (HIT, STALE or MISS)."""

        async def load() -> str:
            rows = await repo.page(db.pool, store_id, cursor, limit + 1)
            return ProductPage(store_id=store_id, products=rows[:limit],
                               next_cursor=rows[limit - 1].product_id if len(rows) > limit else None).model_dump_json()

        return await self.cache.get_or_load(store_id, limit, cursor, load)

    async def get_product(self, store_id: str, product_id: str) -> Product:
        product = await repo.get(db.pool, store_id, product_id)
        if product is None:
            raise HttpError(404, "PRODUCT_NOT_FOUND")
        return product

    async def upsert_product(self, item: ProductUpsert) -> Product:
        """Name and price. Stock only ever comes from inventory events."""
        product = await repo.upsert_metadata(db.pool, item, settings.default_price_paise)
        await self.cache.invalidate(item.store_id)
        return product

    async def apply_event(self, conn: asyncpg.Connection, event: dict) -> bool:
        if event.get("type") not in STOCK_EVENTS:
            return False
        return await repo.apply_stock(conn, StockChanged(**event["data"]), settings.default_price_paise)

    async def rebuild(self, events) -> int:
        """Replays events from the start into an emptied read model."""
        applied = 0
        async with db.transaction() as conn:
            await repo.reset_stock(conn)
            async for event in events(conn):
                applied += await self.apply_event(conn, event)
        await self.cache.invalidate_all()
        return applied


catalog_service = CatalogService()


class CatalogProjector(StreamConsumer):
    """Keeps the read model in step with inventory events. Idempotent and
    order-tolerant: repeats are skipped, and stale versions never overwrite newer ones."""

    stream = INVENTORY_STREAM
    group = "catalog"
    schema = "catalog"

    async def apply(self, conn: asyncpg.Connection, event: dict) -> bool:
        return await catalog_service.apply_event(conn, event)

    async def after_commit(self, event: dict, changed: bool) -> None:
        if changed:
            await catalog_service.cache.invalidate(event["data"]["store_id"])

    async def after_batch(self, changed: list[dict]) -> None:
        # A batch holds many events for the same busy stores: retire each store's pages once.
        # (invalidate never raises: the page TTL bounds staleness if one is lost.)
        for store_id in dict.fromkeys(e["data"]["store_id"] for e in changed):
            await catalog_service.cache.invalidate(store_id)
        await live_board.record(changed)  # the live sale board, in Redis (never raises)


catalog_projector = CatalogProjector()
