"""The live sale board (forecast, rebalancing, war-room snapshot) and "never lose a sale"."""

import os
import unittest
import uuid
from collections import defaultdict
from unittest import mock

import httpx
import orjson
from fastapi.responses import Response

from blinkut.catalog.live import HORIZON_S, live_board, plan, summarize
from blinkut.common import live
from blinkut.common.redisx import redis
from blinkut.common.security import tokens
from blinkut.common.sold_out import sold_out_flag

REDIS = os.environ.get("REDIS_URL")
DSN = os.environ.get("TEST_DATABASE_URL")


def same_city_stores(prefix: str, n: int) -> list[str]:
    """n store ids that place() puts in the same city (so within 2 x 12 km)."""
    by_city = defaultdict(list)
    for i in range(400):
        store = f"{prefix}_store_{i:03d}"
        by_city[live.place(store)[0]].append(store)
    return max(by_city.values(), key=len)[:n]


class Placement(unittest.TestCase):
    def test_deterministic_and_near_its_city(self):
        for i in range(200):
            store = f"store_{i}"
            city, lat, lng = live.place(store)
            self.assertEqual(live.place(store), (city, lat, lng))
            centre = next(c for c in live.CITIES if c[0] == city)
            self.assertLessEqual(live.distance_km((lat, lng), centre[1:3]), live.CITY_RADIUS_KM + 0.5)

    def test_sale_of(self):
        self.assertEqual(live.sale_of("store_17"), "store")
        self.assertEqual(live.sale_of("w0401_store_001"), "w0401_store")


class WarroomPage(unittest.TestCase):
    def test_basemap_key_inserted_only_if_plain(self):
        from blinkut.common.config import settings
        from blinkut.gateway.app import _warroom_page
        with mock.patch.object(settings, "carto_api_key", "abc_123-XYZ_key"):
            self.assertIn(b'const CARTO_KEY = "abc_123-XYZ_key"', _warroom_page())
        with mock.patch.object(settings, "carto_api_key", 'x";alert(1);//'):
            self.assertIn(b'const CARTO_KEY = ""', _warroom_page())
        with mock.patch.object(settings, "carto_api_key", ""):
            self.assertIn(b'const CARTO_KEY = ""', _warroom_page())


class Plan(unittest.TestCase):
    """Forecast and rebalancing, on hand-made numbers."""

    def setUp(self):
        self.a, self.b, self.c = "A", "B", "C"
        self.pos = {"A": (19.07, 72.87), "B": (19.10, 72.90), "C": (28.61, 77.20)}  # A, B in Mumbai; C in Delhi

    def test_fast_seller_gets_units_from_a_slow_neighbour(self):
        items = {("A", "p"): (10, 100), ("B", "p"): (80, 100)}
        rates = {("A", "p"): 0.1}  # 6/min: A sells out in 100 s and needs 60 for the next 10 min
        out = plan(items, rates, self.pos)
        self.assertEqual(out["hot"][0]["store_id"], "A")
        self.assertEqual(out["hot"][0]["sells_out_in_s"], 100)
        self.assertEqual(out["selling_out_soon"], 1)
        need = round(0.1 * HORIZON_S) - 10
        self.assertEqual(out["transfers"], [{"product_id": "p", "from": "B", "to": "A", "qty": need,
                                             "km": out["transfers"][0]["km"]}])
        self.assertLess(out["transfers"][0]["km"], 10)
        self.assertEqual(out["restock"], [])

    def test_donor_keeps_what_it_will_sell_itself(self):
        # B sells 3/min itself: it keeps 1.5 x 30 + 1 = 46 of its 60 and can give 14.
        items = {("A", "p"): (0, 100), ("B", "p"): (60, 100)}
        rates = {("A", "p"): 0.1, ("B", "p"): 0.05}
        out = plan(items, rates, self.pos)
        self.assertEqual(out["transfers"][0]["qty"], 14)
        self.assertEqual(out["restock"][0]["store_id"], "A")
        self.assertEqual(out["restock"][0]["qty"], 50)  # 60 - 14 = 46, rounded up to 5s

    def test_no_transfer_from_another_city_or_another_product(self):
        items = {("A", "p"): (0, 100), ("C", "p"): (100, 100), ("B", "q"): (100, 100)}
        out = plan(items, {("A", "p"): 0.1}, self.pos)
        self.assertEqual(out["transfers"], [])
        self.assertEqual(len(out["restock"]), 1)

    def test_quiet_sale_suggests_nothing(self):
        out = plan({("A", "p"): (5, 5)}, {}, self.pos)
        self.assertEqual((out["hot"], out["transfers"], out["restock"]), ([], [], []))

    def test_summary_totals(self):
        snap = summarize("store", {("store_1", "p"): (0, 5), ("store_1", "q"): (3, 5), ("store_2", "p"): (5, 5)},
                         {("store_1", "q"): 0.5}, {"out_of_range": 0, "rows": 3, "at": 1.0}, 100.0)
        self.assertEqual(snap["totals"], {"stores": 2, "items": 3, "units_total": 15, "units_left": 8,
                                          "units_per_s": 0.5, "items_sold_out": 1})
        s1 = next(s for s in snap["stores"] if s["id"] == "store_1")
        self.assertEqual((s1["a"], s1["t"], s1["r"], s1["out"]), (3, 10, 30.0, 1))


@unittest.skipUnless(REDIS, "set REDIS_URL to run")
class LiveInRedis(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.prefix = f"t{uuid.uuid4().hex[:6]}"
        self.stores = same_city_stores(self.prefix, 3)
        self.product = f"{self.prefix}_prod"

    async def asyncTearDown(self):
        await redis.client.delete(live.items(live.sale_of(self.stores[0])), live.avail(self.product))
        await redis.client.zrem(live.SALES, live.sale_of(self.stores[0]))
        await redis.client.zrem(live.GEO, *self.stores)
        for s in self.stores:
            await sold_out_flag.clear(s, self.product)
        await redis.close()

    def event(self, type_: str, store: str, available: int, total: int = 10, qty: int = 1) -> dict:
        return {"type": type_, "data": {"store_id": store, "product_id": self.product, "available": available,
                                        "total": total, "stock_version": 1, "qty": qty}}

    async def record_sale(self):
        a, b, c = self.stores
        await live_board.record([self.event("inventory.stock_set", s, 10) for s in self.stores])
        await live_board.record([self.event("inventory.reserved", a, 9), self.event("inventory.reserved", a, 0, qty=9),
                                 self.event("inventory.reserved", b, 7, qty=3)])

    async def test_record_and_snapshot(self):
        await self.record_sale()
        a, b, c = self.stores
        self.assertEqual(await redis.client.hget(live.avail(self.product), a), "0")
        snap = await live_board.snapshot()
        self.assertEqual(snap["sale"], live.sale_of(a))
        self.assertEqual(snap["totals"]["units_left"], 0 + 7 + 10)
        self.assertEqual(snap["totals"]["items_sold_out"], 1)
        self.assertGreater(snap["totals"]["units_per_s"], 0)
        self.assertIn(a, {h["store_id"] for h in snap["hot"]})  # sold out while selling

    async def test_sold_out_lists_nearest_stores_with_stock(self):
        await self.record_sale()
        from blinkut.gateway.app import app
        await sold_out_flag.set(self.stores[0], self.product)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test",
                                     headers={"Authorization": f"Bearer {tokens.issue('u_live_test')}"}) as client:
            r = await client.post("/api/v1/cart/reserve", json={"store_id": self.stores[0], "product_id": self.product})
            self.assertEqual(r.status_code, 409)
            body = r.json()
            self.assertEqual(body["error"], "SOLD_OUT")
            listed = [x["store_id"] for x in body["alternatives"]]
            self.assertEqual(set(listed), set(self.stores[1:]))  # both others have stock
            kms = [x["distance_km"] for x in body["alternatives"]]
            self.assertEqual(kms, sorted(kms))  # nearest first

            # Asked to: the gateway reserves at the nearest one that has it instead.
            first = body["alternatives"][0]["store_id"]
            sent = []

            async def fake_forward(base, path, *, json=None, **_kw):
                sent.append(json)
                return Response(orjson.dumps({"reservation_id": "res_x", "expires_at": "2026-12-27T00:00:00Z",
                                              "qty": 1}), status_code=201, media_type="application/json")

            from blinkut.gateway.service import upstream
            with mock.patch.object(upstream, "forward", side_effect=fake_forward):
                r = await client.post("/api/v1/cart/reserve", json={
                    "store_id": self.stores[0], "product_id": self.product, "nearest_if_sold_out": True})
            self.assertEqual(r.status_code, 201)
            self.assertEqual((r.json()["store_id"], r.json()["instead_of"]), (first, self.stores[0]))
            self.assertEqual(sent[0]["store_id"], first)
            self.assertNotIn("nearest_if_sold_out", sent[0])

    async def test_no_alternatives_when_sold_out_everywhere(self):
        await live_board.record([self.event("inventory.stock_set", s, 0) for s in self.stores])
        from blinkut.gateway.service import nearby_stores
        self.assertEqual(await nearby_stores.find(self.stores[0], self.product, 1), [])


@unittest.skipUnless(REDIS and DSN, "set REDIS_URL and TEST_DATABASE_URL to run")
class RecordedWhicheverWayEventsArrive(unittest.IsolatedAsyncioTestCase):
    """Outside a rush, events reach the catalog one at a time (the consumer's single-event
    path). The live board must see those too, not only batches."""

    async def asyncSetUp(self):
        from blinkut.common.db import db
        from tools.migrate import migrate
        await migrate(DSN)
        await db.connect(DSN)
        self.store, self.product = f"t{uuid.uuid4().hex[:6]}_store_1", "p1"

    async def asyncTearDown(self):
        from blinkut.common.db import db
        await redis.client.delete(live.items(live.sale_of(self.store)))
        await redis.client.zrem(live.SALES, live.sale_of(self.store))
        await redis.client.zrem(live.GEO, self.store)
        await db.close()
        await redis.close()

    async def test_single_event_is_recorded(self):
        from blinkut.catalog.service import catalog_projector
        from blinkut.common.events import make_event
        event = make_event("inventory.stock_set", f"{self.store}:{self.product}",
                           {"store_id": self.store, "product_id": self.product, "available": 7, "total": 9,
                            "stock_version": 1})
        self.assertTrue(await catalog_projector.handle(event))
        self.assertEqual(await redis.client.hget(live.items(live.sale_of(self.store)), f"{self.store}|{self.product}"),
                         "7,9")
        self.assertIsNotNone((await redis.client.geopos(live.GEO, self.store))[0])  # on the map


if __name__ == "__main__":
    unittest.main()
