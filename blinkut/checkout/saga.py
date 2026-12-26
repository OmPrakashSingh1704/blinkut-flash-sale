"""The checkout saga, orchestrated by this service:

    reserve (inventory hold) -> charge (payment provider) -> webhook -> confirm (inventory)

Order states: PENDING_PAYMENT -> PAID -> CONFIRMED, or -> CANCELLING -> CANCELLED.
Each step is a conditional state transition, so it is safe to repeat, and two racing
steps (a late webhook and a timeout) can't both win. A sweeper retries any step that
didn't finish because a service was down or a webhook never came.
"""

import asyncio

import asyncpg

from ..common.config import settings
from ..common.db import db
from ..common.events import CHECKOUT_STREAM, make_event
from ..common.log import log
from ..common.metrics import metrics
from ..common.outbox import outbox
from ..common.singleton import Singleton
from .clients import inventory_client, payment_client
from .repository import order_repository as orders
from .schemas import Order

SCHEMA = "checkout"


class CheckoutSaga(metaclass=Singleton):
    async def publish(self, conn: asyncpg.Connection, type_: str, order: Order) -> None:
        await outbox.enqueue(conn, SCHEMA, CHECKOUT_STREAM, make_event(type_, order.id, {
            "order_id": order.id, "user_id": order.user_id, "reservation_id": order.reservation_id,
            "store_id": order.store_id, "product_id": order.product_id, "qty": order.qty,
            "amount_paise": order.amount_paise, "status": order.status, "failure_reason": order.failure_reason,
        }))
        metrics.orders.labels(order.status, order.failure_reason or "").inc()

    async def request_charge(self, order: Order, mock_outcome: str | None = None) -> None:
        result = await payment_client.charge(order.id, order.amount_paise, mock_outcome)
        await orders.set_payment_id(db.pool, order.id, result.payment_id)

    async def on_paid(self, order_id: str, payment_id: str | None) -> None:
        async with db.transaction() as conn:
            order = await orders.transition(conn, order_id, "PENDING_PAYMENT", "PAID", payment_id=payment_id)
            if order is None:
                if await orders.flag_refund(conn, order_id, payment_id):
                    log.warning("payment arrived for a cancelled order, refunding", order_id=order_id)
                return
            await self.publish(conn, "order.paid", order)
        await self.confirm(order_id)

    async def confirm(self, order_id: str) -> None:
        order = await orders.get(db.pool, order_id)
        r = await inventory_client.confirm(order.reservation_id)
        if r.status_code >= 500:
            r.raise_for_status()  # leave it PAID; the sweeper retries
        async with db.transaction() as conn:
            if r.status_code == 200:
                done = await orders.transition(conn, order_id, "PAID", "CONFIRMED")
                if done:
                    await self.publish(conn, "order.confirmed", done)
                    log.info("order confirmed", order_id=order_id)
            elif r.status_code == 409:
                # The hold was released before payment landed: cancel and refund.
                done = await orders.transition(conn, order_id, "PAID", "CANCELLED",
                                               failure_reason="RESERVATION_RELEASED", refund_pending=True)
                if done:
                    await self.publish(conn, "order.cancelled", done)

    async def fail(self, order_id: str, reason: str) -> None:
        if await orders.transition(db.pool, order_id, "PENDING_PAYMENT", "CANCELLING", failure_reason=reason):
            await self.cancel(order_id)

    async def cancel(self, order_id: str) -> None:
        """Compensation: release the inventory hold, then mark the order cancelled."""
        order = await orders.get(db.pool, order_id)
        r = await inventory_client.release(order.reservation_id, "order_cancelled")
        if r.status_code not in (200, 404):
            if r.status_code == 409:
                log.error("cannot release a confirmed reservation", order_id=order_id)
            r.raise_for_status()
        async with db.transaction() as conn:
            done = await orders.transition(conn, order_id, "CANCELLING", "CANCELLED")
            if done:
                await self.publish(conn, "order.cancelled", done)
                log.info("order cancelled", order_id=order_id, reason=done.failure_reason)

    async def refund(self, order: Order) -> None:
        await payment_client.refund(order.id, order.payment_id)
        await orders.mark_refunded(db.pool, order.id)
        log.info("refund issued", order_id=order.id)

    # ---- recovery -------------------------------------------------------------

    async def _retry(self, step: str, order_id: str, coro) -> None:
        try:
            await coro
        except Exception as err:
            log.warning("saga step failed, will retry", step=step, order_id=order_id, error=str(err))

    async def sweep_once(self) -> None:
        pool = db.pool
        for order in await orders.awaiting_charge(pool):
            await self._retry("charge", order.id, self.request_charge(order))
        for order_id in await orders.past_deadline(pool):
            await self._retry("timeout", order_id, self.fail(order_id, "PAYMENT_TIMEOUT"))
        for order_id in await orders.stuck_in(pool, "PAID"):
            await self._retry("confirm", order_id, self.confirm(order_id))
        for order_id in await orders.stuck_in(pool, "CANCELLING", older_than_seconds=0):
            await self._retry("cancel", order_id, self.cancel(order_id))
        for order in await orders.refunds_pending(pool):
            await self._retry("refund", order.id, self.refund(order))

    async def run_sweeper(self) -> None:
        while True:
            try:
                await self.sweep_once()
            except asyncio.CancelledError:
                raise
            except Exception as err:
                log.warning("saga sweep failed", error=str(err))
            await asyncio.sleep(settings.saga_sweep_interval_s)


checkout_saga = CheckoutSaga()
