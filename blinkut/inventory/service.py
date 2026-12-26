"""Inventory business logic. Inventory is the source of truth for stock per store
and product; every stock change publishes an event through the outbox."""

import asyncio
import uuid

import asyncpg

from ..common.config import settings
from ..common.db import db
from ..common.events import INVENTORY_STREAM, make_event
from ..common.http import HttpError
from ..common.log import log
from ..common.metrics import metrics
from ..common.outbox import outbox
from ..common.redisx import redis
from ..common.singleton import Singleton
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

    # ---- sold-out flag ------------------------------------------------------
    # Fast path for an item that just sold out. A stale flag can cause a false
    # "sold out" for at most a second; it can never cause an oversell.

    @staticmethod
    def _sold_out_key(store_id: str, product_id: str) -> str:
        return f"soldout:{store_id}:{product_id}"

    async def _known_sold_out(self, store_id: str, product_id: str) -> bool:
        try:
            return bool(await redis.client.exists(self._sold_out_key(store_id, product_id)))
        except Exception:
            return False  # Redis down: ask Postgres

    async def _flag_sold_out(self, store_id: str, product_id: str) -> None:
        try:
            await redis.client.set(self._sold_out_key(store_id, product_id), "1", px=1_000)
        except Exception:
            pass

    async def _clear_sold_out(self, store_id: str, product_id: str) -> None:
        try:
            await redis.client.delete(self._sold_out_key(store_id, product_id))
        except Exception:
            pass

    # ---- operations ---------------------------------------------------------

    async def reserve(self, req: ReserveRequest, ttl_seconds: float | None = None) -> ReserveResponse:
        if await self._known_sold_out(req.store_id, req.product_id):
            metrics.reservations.labels("sold_out_cached").inc()
            raise HttpError(409, "SOLD_OUT")
        ttl = settings.reservation_ttl_seconds if ttl_seconds is None else ttl_seconds
        async with db.transaction() as conn:
            stock = await repo.take_stock(conn, req.store_id, req.product_id, req.qty)
            if stock is None:
                if not await repo.item_exists(conn, req.store_id, req.product_id):
                    raise HttpError(404, "PRODUCT_NOT_FOUND")
                metrics.reservations.labels("sold_out").inc()
                await self._flag_sold_out(req.store_id, req.product_id)
                raise HttpError(409, "SOLD_OUT")
            reservation = await repo.create_reservation(conn, f"res_{uuid.uuid4().hex}", req.store_id,
                                                        req.product_id, req.user_id, req.qty, ttl)
            await self._publish_stock(conn, "inventory.reserved", stock, reservation_id=reservation.id, qty=req.qty)
        metrics.reservations.labels("ok").inc()
        log.info("reserved", reservation_id=reservation.id, store_id=req.store_id, product_id=req.product_id,
                 qty=req.qty, available=stock.available)
        return ReserveResponse(reservation_id=reservation.id, expires_at=reservation.expires_at, qty=req.qty)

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
        async with db.transaction() as conn:
            r = await repo.mark_open_as(conn, reservation_id, "CONFIRMED")
            if r is None:
                current = await repo.get(conn, reservation_id)
                if current is None:
                    raise HttpError(404, "RESERVATION_NOT_FOUND")
                if current.status == "CONFIRMED":
                    return current
                raise HttpError(409, "RESERVATION_RELEASED")
            await outbox.enqueue(conn, SCHEMA, INVENTORY_STREAM, make_event(
                "inventory.confirmed", self.item_key(r.store_id, r.product_id),
                {"reservation_id": r.id, "store_id": r.store_id, "product_id": r.product_id, "qty": r.qty},
            ))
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
        await self._clear_sold_out(r.store_id, r.product_id)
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
            await self._clear_sold_out(store_id, product_id)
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

    async def seed(self, store_id: str, product_id: str, stock: int) -> StockLevel:
        """Test hook: set the stock for one item and void its open holds."""
        async with db.transaction() as conn:
            await repo.void_open(conn, store_id, product_id)
            level = await repo.set_stock(conn, store_id, product_id, stock)
            await self._publish_stock(conn, "inventory.stock_set", level)
        await self._clear_sold_out(store_id, product_id)
        return level

    async def available(self, store_id: str, product_id: str) -> int | None:
        return await repo.available(db.pool, store_id, product_id)


inventory_service = InventoryService()
