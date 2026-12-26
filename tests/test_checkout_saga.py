"""Checkout's transactions and batched event handling. Needs a Postgres in
TEST_DATABASE_URL (it creates its own tables).  python -m unittest tests.test_checkout_saga -v"""

import json
import os
import unittest
import uuid
from unittest import mock

import asyncpg

from blinkut.common import consumer as consumer_module
from blinkut.common.consumer import StreamConsumer
from blinkut.common.db import db
from blinkut.common.events import make_event
from blinkut.common.http import HttpError
from blinkut.common.security import webhook_signer
from blinkut.checkout.repository import order_repository as orders
from blinkut.checkout.saga import checkout_saga as saga
from blinkut.checkout.schemas import HeldReservation
from blinkut.checkout.service import checkout_service as service
from tools.migrate import migrate

DSN = os.environ.get("TEST_DATABASE_URL")


@unittest.skipUnless(DSN, "set TEST_DATABASE_URL to run")
class CheckoutTransactions(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await migrate(DSN)
        await db.connect(DSN)
        self.user = f"usr_{uuid.uuid4().hex[:12]}"
        patches = [
            mock.patch.object(service, "_claim_hold", side_effect=self._hold),
            mock.patch.object(service, "unit_price", return_value=9900),
            mock.patch.object(saga, "charge_in_background"),  # no provider here
            mock.patch.object(saga, "confirm"),  # no inventory here
            mock.patch.object(saga, "cancel"),
        ]
        for p in patches:
            p.start()
            self.addCleanup(p.stop)

    async def asyncTearDown(self):
        await db.close()

    async def _hold(self, reservation_id, user_id):
        return HeldReservation(id=reservation_id, store_id="s1", product_id="p1", qty=1,
                               user_id=user_id, status="CHECKOUT")

    async def test_order_and_key_commit_together(self):
        res, key = f"res_{uuid.uuid4().hex}", str(uuid.uuid4())
        order, created = await service.checkout(self.user, res, key)
        self.assertTrue(created)
        self.assertEqual(order.status, "PENDING_PAYMENT")
        saga.charge_in_background.assert_called_once()
        again, created_again = await service.checkout(self.user, res, key)
        self.assertEqual((again.id, created_again), (order.id, False))
        other_key, _ = await service.checkout(self.user, res, str(uuid.uuid4()))
        self.assertEqual(other_key.id, order.id)  # one order per reservation, whatever the key
        with self.assertRaises(HttpError) as err:
            await service.checkout(self.user, f"res_{uuid.uuid4().hex}", key)
        self.assertEqual(err.exception.code, "IDEMPOTENCY_KEY_REUSED")

    async def test_failed_order_insert_leaves_no_key(self):
        # The event's insert fails inside the one statement: Postgres keeps none of it.
        res, key = f"res_{uuid.uuid4().hex}", str(uuid.uuid4())
        real = saga.order_event
        bad_event = lambda type_, order: {**real(type_, order), "event_id": "not-a-uuid"}
        with mock.patch.object(saga, "order_event", side_effect=bad_event):
            with self.assertRaises(asyncpg.PostgresError):
                await service.checkout(self.user, res, key)
        self.assertIsNone(await db.pool.fetchval(
            "SELECT 1 FROM checkout.orders WHERE reservation_id = $1", res))
        order, created = await service.checkout(self.user, res, key)  # the retry is a fresh checkout
        self.assertTrue(created)

    def _webhook(self, order_id: str, kind: str = "payment.succeeded"):
        raw = json.dumps({"id": f"evt_{uuid.uuid4().hex}", "type": kind, "order_id": order_id}).encode()
        return raw, webhook_signer.sign(raw)

    async def test_webhook_retry_is_processed_when_the_move_failed(self):
        order, _ = await service.checkout(self.user, f"res_{uuid.uuid4().hex}", str(uuid.uuid4()))
        raw, sig = self._webhook(order.id)
        # The one statement fails (here: its event is invalid): Postgres keeps neither the
        # order's move nor the payment record, so the redelivery is processed, not ignored.
        real = saga.envelope
        bad = lambda type_, order_id: {**real(type_, order_id), "event_id": "not-a-uuid"}
        with mock.patch.object(saga, "envelope", side_effect=bad):
            with self.assertRaises(asyncpg.PostgresError):
                await service.handle_webhook(raw, sig)
        self.assertIsNone(await db.pool.fetchval(
            "SELECT 1 FROM checkout.payment_events WHERE order_id = $1", order.id))
        ack = await service.handle_webhook(raw, sig)  # the provider redelivers the same event
        self.assertFalse(ack.duplicate)
        self.assertEqual((await orders.get(db.pool, order.id)).status, "PAID")
        self.assertTrue((await service.handle_webhook(raw, sig)).duplicate)

    async def test_failed_payment_moves_with_its_record(self):
        order, _ = await service.checkout(self.user, f"res_{uuid.uuid4().hex}", str(uuid.uuid4()))
        raw, sig = self._webhook(order.id, "payment.failed")
        await service.handle_webhook(raw, sig)
        stored = await orders.get(db.pool, order.id)
        self.assertEqual((stored.status, stored.failure_reason), ("CANCELLING", "PAYMENT_FAILED"))
        saga.cancel.assert_called_once()

    async def outbox(self, order_id: str, type_: str) -> dict:
        payload = await db.pool.fetchval(
            "SELECT payload FROM checkout.outbox WHERE key = $1 AND type = $2", order_id, type_)
        self.assertIsNotNone(payload, f"no {type_} event")
        return payload

    async def test_paid_webhook_writes_the_event_and_the_record_with_the_move(self):
        order, _ = await service.checkout(self.user, f"res_{uuid.uuid4().hex}", str(uuid.uuid4()))
        raw, sig = self._webhook(order.id)
        await service.handle_webhook(raw, sig)
        paid = await orders.get(db.pool, order.id)
        event = await self.outbox(order.id, "order.paid")
        # The event's data is built in SQL now; it must be what CheckoutSaga.order_event makes.
        self.assertEqual(event["data"], saga.order_event("order.paid", paid)["data"])
        self.assertEqual((event["key"], event["schema_version"]), (order.id, 1))
        self.assertEqual(await db.pool.fetchval(
            "SELECT type FROM checkout.payment_events WHERE order_id = $1", order.id), "succeeded")

    async def test_payment_for_a_cancelled_order_is_flagged_for_refund(self):
        order, _ = await service.checkout(self.user, f"res_{uuid.uuid4().hex}", str(uuid.uuid4()))
        await orders.move(db.pool, order.id, "PENDING_PAYMENT", "CANCELLED", failure_reason="PAYMENT_TIMEOUT")
        raw, sig = self._webhook(order.id)
        self.assertFalse((await service.handle_webhook(raw, sig)).duplicate)
        stored = await orders.get(db.pool, order.id)
        self.assertEqual((stored.status, stored.refund_status), ("CANCELLED", "PENDING"))
        self.assertTrue((await service.handle_webhook(raw, sig)).duplicate)

    async def test_moves_write_their_events(self):
        order, _ = await service.checkout(self.user, f"res_{uuid.uuid4().hex}", str(uuid.uuid4()))
        await orders.move(db.pool, order.id, "PENDING_PAYMENT", "PAID")
        confirmed = await saga.move(order.id, "PAID", "CONFIRMED", "order.confirmed")
        self.assertEqual(confirmed.status, "CONFIRMED")
        event = await self.outbox(order.id, "order.confirmed")
        self.assertEqual(event["data"], saga.order_event("order.confirmed", confirmed)["data"])
        self.assertIsNone(await saga.move(order.id, "PAID", "CONFIRMED", "order.confirmed"))  # not again
        self.assertEqual(await db.pool.fetchval(
            "SELECT count(*) FROM checkout.outbox WHERE key = $1 AND type = 'order.confirmed'", order.id), 1)


@unittest.skipUnless(DSN, "set TEST_DATABASE_URL to run")
class SweeperQueries(unittest.IsolatedAsyncioTestCase):
    """The saga sweeper runs every 2 s in every checkout process, so its queries must use
    the partial index however Postgres plans them (asyncpg prepares statements)."""

    async def asyncSetUp(self):
        await migrate(DSN)
        await db.connect(DSN)

    async def asyncTearDown(self):
        await db.close()

    async def test_stuck_order_queries_use_the_saga_index_with_generic_plans(self):
        async with db.pool.acquire() as conn:
            await conn.execute("SET plan_cache_mode = force_generic_plan")
            await conn.execute("SET enable_seqscan = off")  # a tiny test table would favour a scan anyway
            for status, sql in orders._STUCK.items():
                await conn.execute(f"PREPARE stuck_{status.lower()}(float8, int) AS {sql}")
                plan = "\n".join(r[0] for r in await conn.fetch(f"EXPLAIN EXECUTE stuck_{status.lower()}(2, 100)"))
                self.assertIn("orders_saga", plan, f"{status}: {plan}")


class ChargeMarkers(unittest.IsolatedAsyncioTestCase):
    """The charge request leaves a Redis marker instead of a database write; the sweeper
    sends the request again only for orders without one."""

    def setUp(self):
        self.redis = mock.AsyncMock()
        p = mock.patch.object(type(consumer_module.redis), "client", new_callable=mock.PropertyMock,
                              return_value=self.redis)
        p.start()
        self.addCleanup(p.stop)

    async def test_sent_request_leaves_a_marker_and_no_database_write(self):
        order = mock.Mock(id="ord_1", amount_paise=9900)
        with mock.patch("blinkut.checkout.saga.payment_client") as provider, \
             mock.patch("blinkut.checkout.saga.orders") as repo:
            provider.charge = mock.AsyncMock()
            await saga.request_charge(order)
        self.redis.set.assert_awaited_once()
        self.assertEqual(self.redis.set.await_args.args[0], "charge-sent:ord_1")
        self.assertEqual(repo.mock_calls, [])

    async def test_sweeper_resends_only_unmarked_orders(self):
        orders_ = [mock.Mock(id="ord_sent"), mock.Mock(id="ord_lost")]
        self.redis.mget.return_value = [b"1", None]
        self.assertEqual([o.id for o in await saga._charges_not_sent(orders_)], ["ord_lost"])

    async def test_without_redis_every_unpaid_order_is_sent_again(self):
        orders_ = [mock.Mock(id="ord_a"), mock.Mock(id="ord_b")]
        self.redis.mget.side_effect = ConnectionError("redis down")
        self.assertEqual(len(await saga._charges_not_sent(orders_)), 2)  # the provider dedupes


class Recorder(StreamConsumer):
    """Writes each event id to a table; an event whose payload says so raises."""
    stream, group, schema = "test-batch", "test-batch", "checkout"

    def __init__(self):
        super().__init__()
        self.order: list[str] = []

    async def apply(self, conn, event):
        self.order.append(f'{event["key"]}{event["data"].get("n", "")}')
        if event["data"].get("explode"):
            raise RuntimeError("bad event")
        await conn.execute("INSERT INTO batch_probe (event_id) VALUES ($1)", event["event_id"])
        return True


class FakeRedis:
    def __init__(self):
        self.acked: list[str] = []
        self.dead: list[dict] = []

    async def xack(self, stream, group, *ids):
        self.acked.extend(ids)

    async def xadd(self, stream, fields, **kwargs):
        self.dead.append(fields)


@unittest.skipUnless(DSN, "set TEST_DATABASE_URL to run")
class BatchedConsumer(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await migrate(DSN)
        await db.connect(DSN)
        await db.pool.execute("CREATE TABLE IF NOT EXISTS batch_probe (event_id text)")
        await db.pool.execute("TRUNCATE batch_probe")
        await db.pool.execute("DELETE FROM checkout.processed_events WHERE consumer = 'test-batch'")
        self.redis = FakeRedis()
        client = mock.patch.object(type(consumer_module.redis), "client", new_callable=mock.PropertyMock,
                                   return_value=self.redis)
        client.start()
        self.addCleanup(client.stop)

    async def asyncTearDown(self):
        await db.close()

    def entries(self, *payloads):
        return [(f"{i}-0", {"event": json.dumps(make_event("probe", f"k{i}", p))}) for i, p in enumerate(payloads)]

    async def stored(self):
        return sorted(r["event_id"] for r in await db.pool.fetch("SELECT event_id FROM batch_probe"))

    async def test_batch_applies_and_acks_everything(self):
        entries = self.entries({}, {}, {}, {})
        await Recorder()._process_batch(entries)
        self.assertEqual(len(await self.stored()), 4)
        self.assertEqual(sorted(self.redis.acked), sorted(m for m, _ in entries))
        await Recorder()._process_batch(entries)  # redelivered: repeats are skipped, still acked
        self.assertEqual(len(await self.stored()), 4)

    async def test_one_bad_event_does_not_hold_back_the_rest(self):
        entries = self.entries({}, {"explode": True}, {}) + [("9-0", {"event": "not json"})]
        await Recorder()._process_batch(entries)
        self.assertEqual(len(await self.stored()), 2)  # the good ones, each once
        self.assertNotIn("1-0", self.redis.acked)  # the bad one stays pending for a retry
        self.assertEqual(len(self.redis.dead), 1)  # the unparseable one went to the DLQ once
        self.assertEqual(sorted(self.redis.acked), ["0-0", "2-0", "9-0"])

    async def test_applied_in_key_order_keeping_each_keys_order(self):
        # Two consumers locking rows in different orders deadlock; key order prevents it.
        entries = [(f"{i}-0", {"event": json.dumps(make_event("probe", key, {"n": i}))})
                   for i, key in enumerate(["b", "a", "b", "a"])]
        recorder = Recorder()
        await recorder._process_batch(entries)
        self.assertEqual(recorder.order, ["a1", "a3", "b0", "b2"])
        self.assertEqual(len(self.redis.acked), 4)


if __name__ == "__main__":
    unittest.main()
