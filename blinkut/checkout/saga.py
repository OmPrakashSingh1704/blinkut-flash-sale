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
from ..common.jitter import jitter_up
from ..common.log import log
from ..common.metrics import metrics
from ..common.outbox import outbox
from ..common.redisx import redis
from ..common.singleton import Singleton
from .clients import inventory_client, payment_client
from .repository import order_repository as orders
from .schemas import Order

SCHEMA = "checkout"


class CheckoutSaga(metaclass=Singleton):
    def __init__(self) -> None:
        self._charges: set[asyncio.Task] = set()  # strong references, so running charges aren't collected

    @staticmethod
    def order_event(type_: str, order) -> dict:
        """An order event. `order` is an Order, or anything with its fields (a draft not yet saved)."""
        return make_event(type_, order.id, {
            "order_id": order.id, "user_id": order.user_id, "reservation_id": order.reservation_id,
            "store_id": order.store_id, "product_id": order.product_id, "qty": order.qty,
            "amount_paise": order.amount_paise, "status": order.status, "failure_reason": order.failure_reason,
        })

    @staticmethod
    def envelope(type_: str, order_id: str) -> dict:
        """An order event without its data, which OrderRepository.move builds from the row."""
        event = make_event(type_, order_id, {})
        del event["data"]
        return event

    async def move(self, order_id: str, from_status: str, to_status: str, event_type: str, **changes) -> Order | None:
        """One statement: the order's move and its event. None if it wasn't in `from_status`."""
        order = await orders.move(db.pool, order_id, from_status, to_status,
                                  envelope=self.envelope(event_type, order_id), stream=CHECKOUT_STREAM, **changes)
        if order:
            self.count(order)
        return order

    @staticmethod
    def count(order: Order) -> None:
        metrics.orders.labels(order.status, order.failure_reason or "").inc()

    async def publish(self, conn: asyncpg.Connection, type_: str, order: Order) -> None:
        await outbox.enqueue(conn, SCHEMA, CHECKOUT_STREAM, self.order_event(type_, order))
        self.count(order)

    async def request_charge(self, order: Order, mock_outcome: str | None = None) -> None:
        """Asks the provider to charge. The provider dedupes on the order id, so a repeat is
        harmless. The order is not written here: the webhook records the payment id. A Redis
        marker tells the sweeper the request went out (no database commit per checkout);
        if the marker is lost, the sweeper just sends the request again."""
        await payment_client.charge(order.id, order.amount_paise, mock_outcome)
        try:
            await redis.client.set(self._sent_key(order.id), 1,
                                   ex=jitter_up(settings.payment_timeout_seconds + settings.hold_margin_seconds))
        except Exception:
            pass

    @staticmethod
    def _sent_key(order_id: str) -> str:
        return f"charge-sent:{order_id}"

    async def _charges_not_sent(self, pending: list[Order]) -> list[Order]:
        if not pending:
            return []
        try:
            sent = await redis.client.mget([self._sent_key(o.id) for o in pending])
        except Exception:
            return pending  # can't tell: send again, the provider dedupes
        return [o for o, mark in zip(pending, sent) if not mark]

    def charge_in_background(self, order: Order, mock_outcome: str | None = None) -> None:
        """Checkout answers without waiting for the provider. If this fails, the sweeper
        charges again (the order id is the provider's idempotency key, so never twice)."""
        task = asyncio.create_task(self.request_charge(order, mock_outcome))
        self._charges.add(task)
        task.add_done_callback(lambda t, order_id=order.id: self._charge_done(t, order_id))

    def _charge_done(self, task: asyncio.Task, order_id: str) -> None:
        self._charges.discard(task)
        if not task.cancelled() and task.exception() is not None:
            log.warning("charge request failed, sweeper will retry", order_id=order_id, error=str(task.exception()))

    async def mark_paid(self, conn: asyncpg.Connection, order_id: str, payment_id: str | None) -> Order | None:
        """Runs in the webhook's transaction, so the event is recorded only if the order moves too."""
        order = await orders.transition(conn, order_id, "PENDING_PAYMENT", "PAID", payment_id=payment_id)
        if order is None:
            if await orders.flag_refund(conn, order_id, payment_id):
                log.warning("payment arrived for a cancelled order, refunding", order_id=order_id)
            return None
        await self.publish(conn, "order.paid", order)
        return order

    async def mark_failed(self, conn, order_id: str, reason: str) -> Order | None:
        return await orders.transition(conn, order_id, "PENDING_PAYMENT", "CANCELLING", failure_reason=reason)

    async def confirm(self, order_id: str, order: Order | None = None) -> None:
        order = order or await orders.get(db.pool, order_id)
        r = await inventory_client.confirm(order.reservation_id)
        if r.status_code >= 500:
            r.raise_for_status()  # leave it PAID; the sweeper retries
        if r.status_code == 200:
            if await self.move(order_id, "PAID", "CONFIRMED", "order.confirmed"):
                log.step("order confirmed", order_id=order_id)
        elif r.status_code == 409:
            # The hold was released before payment landed: cancel and refund.
            await self.move(order_id, "PAID", "CANCELLED", "order.cancelled",
                            failure_reason="RESERVATION_RELEASED", refund_pending=True)

    async def fail(self, order_id: str, reason: str) -> None:
        order = await self.mark_failed(db.pool, order_id, reason)
        if order:
            await self.cancel(order_id, order)

    async def cancel(self, order_id: str, order: Order | None = None) -> None:
        """Compensation: release the inventory hold, then mark the order cancelled."""
        order = order or await orders.get(db.pool, order_id)
        r = await inventory_client.release(order.reservation_id, "order_cancelled")
        if r.status_code not in (200, 404):
            if r.status_code == 409:
                log.error("cannot release a confirmed reservation", order_id=order_id)
            r.raise_for_status()
        done = await self.move(order_id, "CANCELLING", "CANCELLED", "order.cancelled")
        if done:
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
        for order in await self._charges_not_sent(await orders.awaiting_charge(pool)):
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
