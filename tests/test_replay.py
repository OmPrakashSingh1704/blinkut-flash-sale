"""Stream replay tool. The integration test needs TEST_DATABASE_URL and reads
from the Postgres outbox, so it runs without Redis."""

import os
import unittest
import uuid

from blinkut.catalog.service import catalog_projector
from blinkut.common.db import db
from blinkut.common.events import INVENTORY_STREAM
from blinkut.inventory.schemas import ReserveRequest
from blinkut.inventory.service import inventory_service
from tools.migrate import migrate
from tools.replay_stream import Bound, ReplayFilter, parse_args, stream_replayer

DSN = os.environ.get("TEST_DATABASE_URL")


class Parsing(unittest.TestCase):
    def test_bounds(self):
        self.assertEqual(Bound.parse("1766845380000-3").stream_id, "1766845380000-3")
        self.assertEqual(Bound.parse("1766845380000").ms, 1766845380000)
        self.assertEqual(Bound.parse("2026-12-27T14:33:00+00:00").ms, 1798381980000)
        self.assertEqual(Bound.parse("2026-12-27T20:03:00+05:30").ms, 1798381980000)
        self.assertEqual(Bound.parse("2026-12-27T14:33:00").ms, 1798381980000)  # no offset means UTC
        self.assertIsNone(Bound.parse(None))

    def test_filter(self):
        event = {"type": "inventory.reserved", "key": "s:p", "correlation_id": "c1", "event_id": "e1"}
        self.assertTrue(ReplayFilter(type="inventory.reserved", key="s:p").matches(event))
        self.assertFalse(ReplayFilter(correlation_id="other").matches(event))

    def test_consumer_must_match_stream(self):
        with self.assertRaises(SystemExit):
            parse_args(["dry-run", "checkout.events", "--consumer", "catalog"])
        with self.assertRaises(SystemExit):
            parse_args(["apply", "inventory.events"])  # no consumer


@unittest.skipUnless(DSN, "set TEST_DATABASE_URL to run")
class ReplayFromOutbox(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await migrate(DSN)
        await db.connect(DSN)
        self.store, self.product = "s_replay", f"p_{uuid.uuid4().hex[:8]}"

    async def asyncTearDown(self):
        await db.close()

    async def catalog_available(self):
        return await db.pool.fetchval("SELECT available FROM catalog.products WHERE store_id = $1 AND product_id = $2",
                                      self.store, self.product)

    async def test_dry_run_changes_nothing_and_apply_is_idempotent(self):
        await inventory_service.seed(self.store, self.product, 5)
        await inventory_service.reserve(ReserveRequest(store_id=self.store, product_id=self.product,
                                                       user_id="u1", qty=2))
        flt = ReplayFilter(key=f"{self.store}:{self.product}")
        items = [i async for i in stream_replayer.matching(INVENTORY_STREAM, flt, "outbox")]
        self.assertEqual([i.event["type"] for i in items], ["inventory.stock_set", "inventory.reserved"])

        dry = await stream_replayer.dry_run(catalog_projector, items, reprocess=False)
        self.assertEqual([o.result for o in dry], ["would change", "would change"])
        self.assertIsNone(await self.catalog_available())  # rolled back

        applied = await stream_replayer.apply(catalog_projector, items, reprocess=False, side_effects=False)
        self.assertEqual([o.result for o in applied], ["changed", "changed"])
        self.assertEqual(await self.catalog_available(), 3)

        again = await stream_replayer.apply(catalog_projector, items, reprocess=False, side_effects=False)
        self.assertEqual([o.result for o in again], ["already processed", "already processed"])

        forced = await stream_replayer.dry_run(catalog_projector, items, reprocess=True)
        self.assertEqual([o.result for o in forced], ["no change", "no change"])  # older versions never win
        self.assertEqual(await self.catalog_available(), 3)

    async def test_filter_by_correlation_and_limit(self):
        await inventory_service.seed(self.store, self.product, 5)
        flt = ReplayFilter(key=f"{self.store}:{self.product}", limit=1)
        items = [i async for i in stream_replayer.matching(INVENTORY_STREAM, flt, "outbox")]
        self.assertEqual(len(items), 1)
        none = ReplayFilter(key=f"{self.store}:{self.product}", correlation_id="nope")
        self.assertEqual([i async for i in stream_replayer.matching(INVENTORY_STREAM, none, "outbox")], [])


if __name__ == "__main__":
    unittest.main()
