"""Checkout business logic: creating orders idempotently, reading them, and
handling payment webhooks. The saga drives everything after the charge request."""

import hashlib
import json
import time
from types import SimpleNamespace

from ..common.config import settings
from ..common.db import db
from ..common.events import CHECKOUT_STREAM
from ..common.http import HttpError
from ..common.ids import new_id
from ..common.jitter import jitter
from ..common.log import log
from ..common.redisx import redis
from ..common.security import webhook_signer
from ..common.singleflight import SingleFlight
from ..common.singleton import Singleton
from .clients import catalog_client, inventory_client
from .repository import idempotency_repository as keys, order_repository as orders, payment_event_repository
from .saga import checkout_saga as saga
from .schemas import HeldReservation, Order, PaymentEvent, WebhookAck

SUCCEEDED = {"payment.succeeded", "payment_succeeded", "charge.succeeded", "payment.captured",
             "succeeded", "success", "paid", "captured"}
FAILED = {"payment.failed", "payment_failed", "charge.failed", "failed", "failure", "declined"}


class CheckoutService(metaclass=Singleton):
    LOCAL_PRICE_TTL_S = 60  # in-process copy, in front of Redis (jittered)
    LOCAL_PRICE_MAX = 50_000  # items; the copy is dropped and refilled past this

    def __init__(self) -> None:
        self._price_flight = SingleFlight()  # many first checkouts of one item share one lookup
        self._prices: dict[str, tuple[int, float]] = {}  # key -> (price, expires on the monotonic clock)

    @property
    def hold_seconds(self) -> float:
        # The hold must outlive the payment window, so a timeout always releases it first.
        return settings.payment_timeout_seconds + settings.hold_margin_seconds

    async def unit_price(self, store_id: str, product_id: str) -> int:
        """Prices don't change mid-sale. Kept in this process for about a minute, in Redis for
        about an hour (shared by every process); a miss in both goes to the catalog, once per item."""
        key = f"price:{store_id}:{product_id}"
        now = time.monotonic()
        local = self._prices.get(key)
        if local and local[1] > now:
            return local[0]
        price = None
        try:
            cached = await redis.client.get(key)
            if cached:
                price = int(cached)
        except Exception:
            pass
        if price is None:
            price = await self._price_flight.do(key, lambda: self._load_price(key, store_id, product_id))
        if len(self._prices) >= self.LOCAL_PRICE_MAX:
            self._prices.clear()
        self._prices[key] = (price, now + jitter(self.LOCAL_PRICE_TTL_S))
        return price

    async def _load_price(self, key: str, store_id: str, product_id: str) -> int:
        price = None
        try:
            price = await catalog_client.price_paise(store_id, product_id)
        except Exception as err:
            log.warning("catalog unavailable", error=str(err))
        if price is not None:
            try:
                await redis.client.set(key, price, ex=jitter(3600))
            except Exception:
                pass  # caching is best effort
            return price
        raise HttpError(503, "PRICE_UNAVAILABLE", headers={"Retry-After": "1"})

    async def _claim_hold(self, reservation_id: str, user_id: str) -> HeldReservation:
        try:
            r = await inventory_client.hold_for_checkout(reservation_id, user_id, self.hold_seconds)
        except Exception as err:
            log.warning("inventory unavailable", error=str(err))
            raise HttpError(503, "INVENTORY_UNAVAILABLE", headers={"Retry-After": "1"})
        if r.status_code in (404, 409):
            raise HttpError(r.status_code, r.json().get("error", "RESERVATION_UNAVAILABLE"))
        if r.status_code != 200:
            raise HttpError(503, "INVENTORY_UNAVAILABLE", headers={"Retry-After": "1"})
        return HeldReservation(**r.json())

    async def checkout(self, user_id: str, reservation_id: str, idempotency_key: str | None,
                       mock_outcome: str | None = None) -> tuple[Order, bool]:
        """Returns the order and whether it was created by this call."""
        if not idempotency_key or len(idempotency_key) > 200:
            raise HttpError(400, "IDEMPOTENCY_KEY_REQUIRED", "Send an Idempotency-Key header")
        request_hash = hashlib.sha256(reservation_id.encode()).hexdigest()
        pool = db.pool

        # 1. Same key seen before: return the same order, or refuse a different request.
        #    (One query answers both this and step 2.)
        seen_hash, seen_order_id, existing = await orders.prior(pool, user_id, idempotency_key, reservation_id)
        if seen_hash:
            if seen_hash != request_hash:
                raise HttpError(422, "IDEMPOTENCY_KEY_REUSED", "This key was used for a different reservation")
            return await orders.get(pool, seen_order_id), False

        # 2. One order per reservation, whatever key the client sends.
        if existing:
            if existing.user_id != user_id:
                raise HttpError(404, "RESERVATION_NOT_FOUND")
            await keys.remember(pool, user_id, idempotency_key, request_hash, existing.id)
            return existing, False

        # 3. Claim the hold and extend it to cover the payment window.
        hold = await self._claim_hold(reservation_id, user_id)
        amount = await self.unit_price(hold.store_id, hold.product_id) * hold.qty

        # 4. Create the order, its event and the idempotency key in one statement (one commit,
        #    one round trip). The unique reservation_id settles a race between two requests.
        draft = SimpleNamespace(id=new_id("ord_"), user_id=user_id, reservation_id=reservation_id,
                                store_id=hold.store_id, product_id=hold.product_id, qty=hold.qty,
                                amount_paise=amount, status="PENDING_PAYMENT", failure_reason=None)
        order = await orders.create_with_event(pool, draft, settings.payment_timeout_seconds,
                                               saga.order_event("order.created", draft), CHECKOUT_STREAM,
                                               idempotency_key, request_hash)
        if order:
            saga.count(order)
        else:
            order = await orders.by_reservation(pool, reservation_id)
            await keys.remember(pool, user_id, idempotency_key, request_hash, order.id)
            return order, False

        # 5. Ask for payment without waiting: the buyer gets PENDING_PAYMENT now, and the
        #    webhook moves the order on. If the request fails, the sweeper retries it.
        saga.charge_in_background(order, mock_outcome)
        log.step("order created", order_id=order.id, reservation_id=reservation_id, amount_paise=amount)
        return order, True

    async def get_order(self, user_id: str, order_id: str) -> Order:
        order = await orders.get(db.pool, order_id)
        if order is None or order.user_id != user_id:
            raise HttpError(404, "ORDER_NOT_FOUND")
        return order

    @staticmethod
    def parse_webhook(raw: bytes, payload: dict) -> PaymentEvent:
        data = payload.get("data") if isinstance(payload.get("data"), dict) else {}
        order_id = payload.get("order_id") or data.get("order_id") or (data.get("metadata") or {}).get("order_id")
        outcome = None
        for value in (payload.get("type"), payload.get("event"), payload.get("status"), data.get("status")):
            if isinstance(value, str) and value.lower() in SUCCEEDED | FAILED:
                outcome = "succeeded" if value.lower() in SUCCEEDED else "failed"
                break
        if not order_id or not outcome:
            raise HttpError(400, "UNRECOGNISED_EVENT", "Need an order_id and a success or failure type")
        return PaymentEvent(
            event_id=str(payload.get("id") or payload.get("event_id") or hashlib.sha256(raw).hexdigest()),
            order_id=str(order_id), outcome=outcome,
            payment_id=payload.get("payment_id") or data.get("payment_id") or data.get("id"),
        )

    async def handle_webhook(self, raw: bytes, signature: str | None) -> WebhookAck:
        if not webhook_signer.verify(signature, raw):
            raise HttpError(401, "INVALID_SIGNATURE")
        try:
            payload = json.loads(raw)
        except ValueError:
            raise HttpError(400, "INVALID_JSON")
        event = self.parse_webhook(raw, payload)

        # Providers redeliver: record each event once and ignore repeats. The record and the
        # order's move commit together: if the move fails, so does the record, and the
        # provider's retry is processed instead of being dropped as a duplicate.
        succeeded = event.outcome == "succeeded"
        record = (event.event_id, event.outcome, payload)
        # The usual case, in one statement: the order moves out of PENDING_PAYMENT, with its
        # event (order.paid) and the payment record.
        if succeeded:
            moved = await saga.move(event.order_id, "PENDING_PAYMENT", "PAID", "order.paid",
                                    payment_id=event.payment_id, payment_event=record)
        else:
            moved = await orders.move(db.pool, event.order_id, "PENDING_PAYMENT", "CANCELLING",
                                      failure_reason="PAYMENT_FAILED", payment_event=record)
        if moved is None:
            # It didn't move: a repeat, or a payment for an order already given up on (flag
            # a refund). The record and any change still commit together.
            async with db.transaction() as conn:
                if not await payment_event_repository.record_once(conn, event, payload):
                    return WebhookAck(duplicate=True)
                if succeeded:
                    moved = await saga.mark_paid(conn, event.order_id, event.payment_id)
                else:
                    moved = await saga.mark_failed(conn, event.order_id, "PAYMENT_FAILED")
        log.step("payment webhook", order_id=event.order_id, outcome=event.outcome, event_id=event.event_id)
        if moved:
            try:  # inventory steps; the state change is saved, so the sweeper finishes them if this fails
                if succeeded:
                    await saga.confirm(event.order_id, moved)
                else:
                    await saga.cancel(event.order_id, moved)
            except Exception as err:
                log.warning("webhook follow-up failed, sweeper will retry", order_id=event.order_id, error=str(err))
        return WebhookAck()


checkout_service = CheckoutService()
