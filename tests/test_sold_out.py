"""After a sell-out the gateway answers repeat reserves itself, from the shared flag."""

import os
import unittest
import uuid

import httpx

from blinkut.common.jitter import SPREAD
from blinkut.common.redisx import redis
from blinkut.common.security import tokens
from blinkut.common.sold_out import sold_out_flag

REDIS = os.environ.get("REDIS_URL")


@unittest.skipUnless(REDIS, "set REDIS_URL to run")
class GatewayAnswersSoldOut(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        from blinkut.gateway.app import app
        self.store, self.product = f"s_{uuid.uuid4().hex[:8]}", "p1"
        # No inventory is running here: a reserve that is forwarded fails upstream (503).
        self.client = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test",
                                        headers={"Authorization": f"Bearer {tokens.issue('u_sold_out_test')}"})

    async def asyncTearDown(self):
        await self.client.aclose()
        await sold_out_flag.clear(self.store, self.product)
        await redis.close()

    async def reserve(self):
        return await self.client.post("/api/v1/cart/reserve",
                                      json={"store_id": self.store, "product_id": self.product, "qty": 1})

    async def test_flag_set_answers_409_without_inventory(self):
        await sold_out_flag.set(self.store, self.product)
        r = await self.reserve()
        self.assertEqual(r.status_code, 409)
        self.assertEqual(r.json()["error"], "SOLD_OUT")

    async def test_no_flag_goes_to_inventory(self):
        r = await self.reserve()
        self.assertEqual(r.status_code, 503)  # forwarded: inventory is not running in this test

    async def test_flag_cleared_when_units_return(self):
        await sold_out_flag.set(self.store, self.product)
        await sold_out_flag.clear(self.store, self.product)
        self.assertEqual((await self.reserve()).status_code, 503)

    async def test_flag_expires_on_its_own(self):
        await sold_out_flag.set(self.store, self.product)
        ttl_ms = await redis.client.pttl(sold_out_flag.key(self.store, self.product))
        # A false "sold out" lasts about a second: 1 s, jittered by up to SPREAD either way.
        self.assertTrue(0 < ttl_ms <= sold_out_flag.TTL_MS * (1 + SPREAD))
