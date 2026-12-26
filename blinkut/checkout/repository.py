"""SQL for orders, idempotency keys and payment events. Every state change is a
conditional UPDATE on the current status, so repeated or racing steps can't
both apply."""

import asyncpg

from ..common.singleton import Singleton
from .schemas import Order, PaymentEvent


def _order(row) -> Order | None:
    return Order(**row) if row else None


# An order event's data, built in SQL from the moved row `o` (the same fields as
# CheckoutSaga.order_event), so a state change and its event go in one statement.
ORDER_EVENT_DATA = """jsonb_build_object(
    'order_id', o.id, 'user_id', o.user_id, 'reservation_id', o.reservation_id,
    'store_id', o.store_id, 'product_id', o.product_id, 'qty', o.qty,
    'amount_paise', o.amount_paise, 'status', o.status, 'failure_reason', o.failure_reason)"""


class OrderRepository(metaclass=Singleton):
    async def prior(self, conn, user_id: str, key: str, reservation_id: str):
        """Both checks a checkout starts with, in one round trip: has this idempotency key
        been used (its request hash and order id), and does the reservation already have an order?"""
        row = await conn.fetchrow(
            """SELECT k.request_hash, k.order_id AS key_order_id,
                      (SELECT to_jsonb(o) FROM checkout.orders o WHERE o.reservation_id = $3) AS existing
                 FROM (SELECT 1) AS one
                 LEFT JOIN checkout.idempotency_keys k ON k.user_id = $1 AND k.key = $2""",
            user_id, key, reservation_id)
        return row["request_hash"], row["key_order_id"], _order(row["existing"])

    async def get(self, conn, order_id: str) -> Order | None:
        return _order(await conn.fetchrow("SELECT * FROM checkout.orders WHERE id = $1", order_id))

    async def by_reservation(self, conn, reservation_id: str) -> Order | None:
        return _order(await conn.fetchrow("SELECT * FROM checkout.orders WHERE reservation_id = $1", reservation_id))

    async def create_with_event(self, conn, draft, pay_window_seconds: float, event: dict, stream: str,
                                idempotency_key: str, request_hash: str) -> Order | None:
        """The order, its order.created event (outbox) and the idempotency key in one statement:
        one round trip and one transaction instead of five round trips (begin, three inserts,
        commit). None, and nothing written, if this reservation already has an order."""
        return _order(await conn.fetchrow(
            """WITH o AS (
                 INSERT INTO checkout.orders (id, user_id, reservation_id, store_id, product_id, qty,
                                              amount_paise, status, pay_deadline)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, 'PENDING_PAYMENT', now() + make_interval(secs => $8))
                 ON CONFLICT (reservation_id) DO NOTHING RETURNING *
               ), e AS (
                 INSERT INTO checkout.outbox (event_id, stream, type, key, payload)
                 SELECT $9::uuid, $10, $11, $12, $13::jsonb FROM o
               ), k AS (
                 INSERT INTO checkout.idempotency_keys (user_id, key, request_hash, order_id)
                 SELECT o.user_id, $14, $15, o.id FROM o ON CONFLICT DO NOTHING
               )
               SELECT * FROM o""",
            draft.id, draft.user_id, draft.reservation_id, draft.store_id, draft.product_id, draft.qty,
            draft.amount_paise, float(pay_window_seconds),
            event["event_id"], stream, event["type"], event["key"], event,
            idempotency_key, request_hash,
        ))

    async def transition(self, conn, order_id: str, from_status: str, to_status: str, *,
                         failure_reason: str | None = None, payment_id: str | None = None,
                         refund_pending: bool = False) -> Order | None:
        """Moves the order only if it is still in `from_status`."""
        return _order(await conn.fetchrow(
            """UPDATE checkout.orders
                  SET status = $3,
                      failure_reason = COALESCE($4, failure_reason),
                      payment_id = COALESCE(payment_id, $5),
                      refund_status = CASE WHEN $6 THEN 'PENDING' ELSE refund_status END,
                      updated_at = now()
                WHERE id = $1 AND status = $2 RETURNING *""",
            order_id, from_status, to_status, failure_reason, payment_id, refund_pending,
        ))

    async def move(self, conn, order_id: str, from_status: str, to_status: str, *,
                   envelope: dict | None = None, stream: str | None = None,
                   failure_reason: str | None = None, payment_id: str | None = None,
                   refund_pending: bool = False, payment_event: tuple[str, str, dict] | None = None) -> Order | None:
        """Moves the order only if it is still in `from_status`, and in the same statement
        (one round trip, one transaction) writes its event to the outbox (`envelope`: the
        event without its data, which is built from the moved row) and records the payment
        event (event id, type, payload) that caused it. Nothing is written if it didn't move."""
        return _order(await conn.fetchrow(
            f"""WITH o AS (
                  UPDATE checkout.orders
                     SET status = $3,
                         failure_reason = COALESCE($4, failure_reason),
                         payment_id = COALESCE(payment_id, $5),
                         refund_status = CASE WHEN $6 THEN 'PENDING' ELSE refund_status END,
                         updated_at = now()
                   WHERE id = $1 AND status = $2 RETURNING *
                ), e AS (
                  INSERT INTO checkout.outbox (event_id, stream, type, key, payload)
                  SELECT $7::uuid, $8, $9, o.id, $10::jsonb || jsonb_build_object('data', {ORDER_EVENT_DATA})
                    FROM o WHERE $7::uuid IS NOT NULL
                ), p AS (
                  INSERT INTO checkout.payment_events (event_id, order_id, type, payload)
                  SELECT $11, o.id, $12, $13::jsonb FROM o WHERE $11::text IS NOT NULL
                  ON CONFLICT DO NOTHING
                )
                SELECT * FROM o""",
            order_id, from_status, to_status, failure_reason, payment_id, refund_pending,
            envelope["event_id"] if envelope else None, stream, envelope["type"] if envelope else None, envelope,
            *(payment_event or (None, None, None)),
        ))

    async def flag_refund(self, conn, order_id: str, payment_id: str | None) -> bool:
        """Payment landed on an order we already gave up on."""
        return bool(await conn.fetchval(
            """UPDATE checkout.orders SET refund_status = 'PENDING', payment_id = COALESCE(payment_id, $2),
                      updated_at = now()
                WHERE id = $1 AND status IN ('CANCELLING', 'CANCELLED') AND refund_status = 'NONE' RETURNING id""",
            order_id, payment_id,
        ))

    async def mark_refunded(self, conn, order_id: str) -> None:
        await conn.execute("UPDATE checkout.orders SET refund_status = 'DONE', updated_at = now() WHERE id = $1",
                           order_id)

    # ---- saga sweeper queries -----------------------------------------------

    async def awaiting_charge(self, conn, limit: int = 500) -> list[Order]:
        """Unpaid orders whose charge request may not have gone out (the saga checks)."""
        rows = await conn.fetch(
            """SELECT * FROM checkout.orders WHERE status = 'PENDING_PAYMENT'
                AND pay_deadline > now() AND created_at < now() - interval '3 seconds'
                ORDER BY created_at LIMIT $1""", limit)
        return [Order(**r) for r in rows]

    async def past_deadline(self, conn, limit: int = 100) -> list[str]:
        rows = await conn.fetch("""SELECT id FROM checkout.orders
                                    WHERE status = 'PENDING_PAYMENT' AND pay_deadline < now() LIMIT $1""", limit)
        return [r["id"] for r in rows]

    # The status is written into the SQL, not passed as a parameter: asyncpg prepares
    # statements, and with a generic plan Postgres can't tell that "status = $1" fits the
    # partial index orders_saga, so it scanned every order ever placed, on every sweep.
    _STUCK = {status: f"""SELECT id FROM checkout.orders WHERE status = '{status}'
                           AND updated_at < now() - make_interval(secs => $1) LIMIT $2"""
              for status in ("PAID", "CANCELLING")}

    async def stuck_in(self, conn, status: str, older_than_seconds: float = 2, limit: int = 100) -> list[str]:
        rows = await conn.fetch(self._STUCK[status], float(older_than_seconds), limit)
        return [r["id"] for r in rows]

    async def refunds_pending(self, conn, limit: int = 100) -> list[Order]:
        rows = await conn.fetch("SELECT * FROM checkout.orders WHERE refund_status = 'PENDING' LIMIT $1", limit)
        return [Order(**r) for r in rows]


class IdempotencyRepository(metaclass=Singleton):
    async def remember(self, conn, user_id: str, key: str, request_hash: str, order_id: str) -> None:
        await conn.execute(
            """INSERT INTO checkout.idempotency_keys (user_id, key, request_hash, order_id)
               VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING""", user_id, key, request_hash, order_id)


class PaymentEventRepository(metaclass=Singleton):
    async def record_once(self, conn, event: PaymentEvent, payload: dict) -> bool:
        """False if this event id was seen before."""
        status = await conn.execute(
            """INSERT INTO checkout.payment_events (event_id, order_id, type, payload) VALUES ($1, $2, $3, $4)
               ON CONFLICT DO NOTHING""", event.event_id, event.order_id, event.outcome, payload)
        return status.endswith(" 1")


order_repository = OrderRepository()
idempotency_repository = IdempotencyRepository()
payment_event_repository = PaymentEventRepository()
