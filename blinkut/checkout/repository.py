"""SQL for orders, idempotency keys and payment events. Every state change is a
conditional UPDATE on the current status, so repeated or racing steps can't
both apply."""

import asyncpg

from ..common.singleton import Singleton
from .schemas import Order, PaymentEvent


def _order(row) -> Order | None:
    return Order(**row) if row else None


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

    async def create(self, conn: asyncpg.Connection, order_id: str, user_id: str, reservation_id: str, store_id: str,
                     product_id: str, qty: int, amount_paise: int, pay_window_seconds: float) -> Order | None:
        """None if an order for this reservation already exists."""
        return _order(await conn.fetchrow(
            """INSERT INTO checkout.orders (id, user_id, reservation_id, store_id, product_id, qty, amount_paise,
                                            status, pay_deadline)
               VALUES ($1, $2, $3, $4, $5, $6, $7, 'PENDING_PAYMENT', now() + make_interval(secs => $8))
               ON CONFLICT (reservation_id) DO NOTHING RETURNING *""",
            order_id, user_id, reservation_id, store_id, product_id, qty, amount_paise, float(pay_window_seconds),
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

    async def flag_refund(self, conn, order_id: str, payment_id: str | None) -> bool:
        """Payment landed on an order we already gave up on."""
        return bool(await conn.fetchval(
            """UPDATE checkout.orders SET refund_status = 'PENDING', payment_id = COALESCE(payment_id, $2),
                      updated_at = now()
                WHERE id = $1 AND status IN ('CANCELLING', 'CANCELLED') AND refund_status = 'NONE' RETURNING id""",
            order_id, payment_id,
        ))

    async def set_payment_id(self, conn, order_id: str, payment_id: str) -> None:
        await conn.execute("UPDATE checkout.orders SET payment_id = $2 WHERE id = $1 AND payment_id IS NULL",
                           order_id, payment_id)

    async def mark_refunded(self, conn, order_id: str) -> None:
        await conn.execute("UPDATE checkout.orders SET refund_status = 'DONE', updated_at = now() WHERE id = $1",
                           order_id)

    # ---- saga sweeper queries -----------------------------------------------

    async def awaiting_charge(self, conn, limit: int = 100) -> list[Order]:
        rows = await conn.fetch(
            """SELECT * FROM checkout.orders WHERE status = 'PENDING_PAYMENT' AND payment_id IS NULL
                AND pay_deadline > now() AND created_at < now() - interval '3 seconds' LIMIT $1""", limit)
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
