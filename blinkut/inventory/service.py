"""Inventory business logic. Inventory is the source of truth for stock per store
and product; every stock change publishes an event through the outbox."""

import asyncio
import time

import asyncpg
import orjson

from ..common import live
from ..common.config import settings
from ..common.db import db
from ..common.events import INVENTORY_STREAM, make_event
from ..common.http import HttpError
from ..common.ids import new_id
from ..common.jitter import jitter
from ..common.log import log
from ..common.metrics import metrics
from ..common.outbox import outbox
from ..common.redisx import redis
from ..common.singleton import Singleton
from ..common.sold_out import sold_out_flag
from .repository import inventory_repository as repo
from .schemas import ReserveRequest, ReserveResponse, Reservation, StockLevel

SCHEMA = "inventory"


class InventoryService(metaclass=Singleton):
    # ---- events -------------------------------------------------------------

    @staticmethod
    def item_key(store_id: str, product_id: str) -> str:
        return f"{store_id}:{product_id}"

    async def _publish_stock(self, conn: asyncpg.Connection, type_: str, stock: StockLevel, **extra) -> None:
        await outbox.enqueue(conn, SCHEMA, INVENTORY_STREAM, make_event(
            type_, self.item_key(stock.store_id, stock.product_id),
            {"store_id": stock.store_id, "product_id": stock.product_id, "available": stock.available,
             "total": stock.total, "stock_version": stock.version, **extra},
        ))

    # ---- operations ---------------------------------------------------------

    @staticmethod
    def envelope(type_: str, key: str = "") -> dict:
        """An event without its data, for the single-statement writes that build the data in SQL."""
        event = make_event(type_, key, {})
        del event["data"]
        return event

    async def reserve(self, req: ReserveRequest, ttl_seconds: float | None = None) -> ReserveResponse:
        # The gateway has just checked the sold-out flag (in the same Redis call as its rate
        # limits), so it isn't checked again here; the conditional UPDATE decides anyway.
        ttl = settings.reservation_ttl_seconds if ttl_seconds is None else ttl_seconds
        key = self.item_key(req.store_id, req.product_id)
        done = await repo.reserve(db.pool, new_id("res_"), req.store_id, req.product_id, req.user_id, req.qty,
                                  ttl, self.envelope("inventory.reserved", key), INVENTORY_STREAM)
        if done is None:
            if not await repo.item_exists(db.pool, req.store_id, req.product_id):
                raise HttpError(404, "PRODUCT_NOT_FOUND")
            metrics.reservations.labels("sold_out").inc()
            await sold_out_flag.set(req.store_id, req.product_id)
            raise HttpError(409, "SOLD_OUT")
        stock, reservation_id, expires_at = done
        metrics.reservations.labels("ok").inc()
        log.step("reserved", reservation_id=reservation_id, store_id=req.store_id, product_id=req.product_id,
                 qty=req.qty, available=stock.available)
        return ReserveResponse(reservation_id=reservation_id, expires_at=expires_at, qty=req.qty)

    async def get(self, reservation_id: str) -> Reservation:
        reservation = await repo.get(db.pool, reservation_id)
        if reservation is None:
            raise HttpError(404, "RESERVATION_NOT_FOUND")
        return reservation

    async def hold_for_checkout(self, reservation_id: str, user_id: str, hold_seconds: float) -> Reservation:
        """Checkout claims the hold and extends it to cover the payment window. Idempotent."""
        held = await repo.mark_checkout(db.pool, reservation_id, user_id, hold_seconds)
        if held:
            return held
        current = await repo.get(db.pool, reservation_id)
        if current is None or current.user_id != user_id:
            raise HttpError(404, "RESERVATION_NOT_FOUND")
        if current.status in ("CHECKOUT", "CONFIRMED"):
            return current
        raise HttpError(409, "RESERVATION_EXPIRED")

    async def confirm(self, reservation_id: str) -> Reservation:
        """Payment succeeded, so the units are sold. Idempotent; refused if the hold was released."""
        r = await repo.confirm(db.pool, reservation_id, self.envelope("inventory.confirmed"), INVENTORY_STREAM)
        if r is None:  # not open: already confirmed (a repeat), released, or unknown
            current = await repo.get(db.pool, reservation_id)
            if current is None:
                raise HttpError(404, "RESERVATION_NOT_FOUND")
            if current.status == "CONFIRMED":
                return current
            raise HttpError(409, "RESERVATION_RELEASED")
        return r

    async def _restock(self, conn: asyncpg.Connection, store_id: str, product_id: str, qty: int,
                       reservation_ids: list[str], reason: str) -> None:
        stock = await repo.return_stock(conn, store_id, product_id, qty)
        if stock:
            await self._publish_stock(conn, "inventory.released", stock,
                                      reservation_ids=reservation_ids, qty=qty, reason=reason)

    async def release(self, reservation_id: str, reason: str) -> Reservation:
        """Compensation: give the units back. Idempotent."""
        async with db.transaction() as conn:
            r = await repo.mark_open_as(conn, reservation_id, "RELEASED")
            if r is None:
                current = await repo.get(conn, reservation_id)
                if current is None:
                    raise HttpError(404, "RESERVATION_NOT_FOUND")
                if current.status == "CONFIRMED":
                    raise HttpError(409, "RESERVATION_CONFIRMED")
                return current
            await self._restock(conn, r.store_id, r.product_id, r.qty, [r.id], reason)
        await sold_out_flag.clear(r.store_id, r.product_id)
        return r

    async def sweep_expired(self, limit: int = 500) -> int:
        """Releases expired holds in one transaction. Returns how many."""
        async with db.transaction() as conn:
            expired = await repo.expire_batch(conn, limit)
            groups: dict[tuple[str, str], list[Reservation]] = {}
            for r in expired:
                groups.setdefault((r.store_id, r.product_id), []).append(r)
            # Sorted so two sweepers can never deadlock on the stock rows.
            for store_id, product_id in sorted(groups):
                items = groups[(store_id, product_id)]
                await self._restock(conn, store_id, product_id, sum(r.qty for r in items),
                                    [r.id for r in items], "expired")
        for store_id, product_id in groups:
            await sold_out_flag.clear(store_id, product_id)
        return len(expired)

    async def run_sweeper(self) -> None:
        while True:
            try:
                released = await self.sweep_expired()
                if released:
                    log.info("released expired reservations", count=released)
            except asyncio.CancelledError:
                raise
            except Exception as err:
                log.warning("expiry sweep failed", error=str(err))
            await asyncio.sleep(settings.sweep_interval_s)

    INVARIANT_EVERY_S = 15

    async def run_invariant_check(self) -> None:
        """Every 15 s: are any stock rows out of range (an oversell)? Sets a metric for the
        alert and publishes the result for the war room (live:invariant in Redis)."""
        while True:
            try:
                bad, rows = await repo.check_stock(db.pool)
                metrics.stock_out_of_range.set(bad)
                await redis.client.set(live.INVARIANT, orjson.dumps(
                    {"out_of_range": bad, "rows": rows, "at": round(time.time(), 3)}), ex=120)
                if bad:
                    log.error("stock rows out of range", rows=bad)
            except asyncio.CancelledError:
                raise
            except Exception as err:
                log.warning("stock check failed", error=str(err))
            await asyncio.sleep(jitter(self.INVARIANT_EVERY_S))

    async def seed(self, store_id: str, product_id: str, stock: int) -> StockLevel:
        """Test hook: set the stock for one item and void its open holds."""
        async with db.transaction() as conn:
            await repo.void_open(conn, store_id, product_id)
            level = await repo.set_stock(conn, store_id, product_id, stock)
            await self._publish_stock(conn, "inventory.stock_set", level)
        await sold_out_flag.clear(store_id, product_id)
        return level

    async def available(self, store_id: str, product_id: str) -> int | None:
        return await repo.available(db.pool, store_id, product_id)


inventory_service = InventoryService()
