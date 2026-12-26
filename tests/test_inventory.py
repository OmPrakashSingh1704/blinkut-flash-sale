"""Concurrency tests for zero oversell. Needs a Postgres in TEST_DATABASE_URL
(it creates its own tables).  python -m unittest tests.test_inventory -v"""

import asyncio
import os
import unittest
import uuid

from blinkut.common.db import db
from blinkut.common.http import HttpError
from blinkut.inventory.schemas import ReserveRequest
from blinkut.inventory.service import inventory_service as service
from tools.migrate import migrate

DSN = os.environ.get("TEST_DATABASE_URL")


@unittest.skipUnless(DSN, "set TEST_DATABASE_URL to run")
class ZeroOversell(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await migrate(DSN)
        await db.connect(DSN)
        self.store, self.product = "s1", f"p_{uuid.uuid4().hex[:8]}"

    async def asyncTearDown(self):
        await db.close()

    def request(self, user: str, qty: int = 1) -> ReserveRequest:
        return ReserveRequest(store_id=self.store, product_id=self.product, user_id=user, qty=qty)

    async def attempt(self, user: str, qty: int = 1):
        try:
            return await service.reserve(self.request(user, qty))
        except HttpError as err:
            return err.code

    async def test_hammer_one_item(self):
        await service.seed(self.store, self.product, 50)
        results = await asyncio.gather(*(self.attempt(f"u{i}") for i in range(600)))
        ok = [r for r in results if not isinstance(r, str)]
        self.assertEqual(len(ok), 50)
        self.assertTrue(all(r == "SOLD_OUT" for r in results if isinstance(r, str)))
        self.assertEqual(await service.available(self.store, self.product), 0)

    async def event(self, type_: str, reservation_id: str) -> dict:
        return await db.pool.fetchval(
            "SELECT payload FROM inventory.outbox WHERE type = $1 AND payload->'data'->>'reservation_id' = $2",
            type_, reservation_id)

    async def test_reserve_and_confirm_write_their_events(self):
        # Both build their event's data in SQL now: it must carry what consumers read.
        await service.seed(self.store, self.product, 5)
        held = await service.reserve(self.request("buyer", qty=2))
        event = await self.event("inventory.reserved", held.reservation_id)
        self.assertEqual(event["key"], f"{self.store}:{self.product}")
        self.assertEqual(event["data"], {"store_id": self.store, "product_id": self.product, "available": 3,
                                         "total": 5, "stock_version": 2, "reservation_id": held.reservation_id,
                                         "qty": 2})
        confirmed = await service.confirm(held.reservation_id)
        self.assertEqual(confirmed.status, "CONFIRMED")
        event = await self.event("inventory.confirmed", held.reservation_id)
        self.assertEqual(event["key"], f"{self.store}:{self.product}")
        self.assertEqual(event["data"], {"reservation_id": held.reservation_id, "store_id": self.store,
                                         "product_id": self.product, "qty": 2})
        again = await service.confirm(held.reservation_id)  # a repeat: same answer, no second event
        self.assertEqual(again.status, "CONFIRMED")
        self.assertEqual(await db.pool.fetchval(
            "SELECT count(*) FROM inventory.outbox WHERE type = 'inventory.confirmed' "
            "AND payload->'data'->>'reservation_id' = $1", held.reservation_id), 1)

    async def test_sold_out_writes_nothing(self):
        await service.seed(self.store, self.product, 1)
        await service.reserve(self.request("first"))
        self.assertEqual(await self.attempt("second"), "SOLD_OUT")
        self.assertEqual(await db.pool.fetchval(
            "SELECT count(*) FROM inventory.reservations WHERE store_id = $1 AND product_id = $2",
            self.store, self.product), 1)

    async def test_mixed_quantities_never_oversell(self):
        await service.seed(self.store, self.product, 37)
        results = await asyncio.gather(*(self.attempt(f"u{i}", qty=1 + i % 4) for i in range(300)))
        sold = sum(1 + i % 4 for i, r in enumerate(results) if not isinstance(r, str))
        self.assertLessEqual(sold, 37)
        self.assertEqual(await service.available(self.store, self.product), 37 - sold)

    async def test_release_and_expiry_return_stock(self):
        await service.seed(self.store, self.product, 2)
        first = await service.reserve(self.request("a"))
        await service.reserve(self.request("b"), ttl_seconds=0.01)
        self.assertEqual(await service.available(self.store, self.product), 0)
        await service.release(first.reservation_id, "test")
        await service.release(first.reservation_id, "test")  # idempotent: no double restock
        self.assertEqual(await service.available(self.store, self.product), 1)
        await asyncio.sleep(0.05)
        await service.sweep_expired()
        self.assertEqual(await service.available(self.store, self.product), 2)

    async def test_confirm_after_release_is_refused(self):
        await service.seed(self.store, self.product, 1)
        r = await service.reserve(self.request("a"))
        await service.release(r.reservation_id, "test")
        with self.assertRaises(HttpError) as caught:
            await service.confirm(r.reservation_id)
        self.assertEqual(caught.exception.code, "RESERVATION_RELEASED")


if __name__ == "__main__":
    unittest.main()
