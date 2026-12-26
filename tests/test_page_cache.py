"""The gateway serves fresh catalog pages from Redis without calling the catalog."""

import os
import unittest
import uuid

import httpx

from blinkut.common.page_cache import page_cache_keys as keys, page_cache_reader
from blinkut.common.redisx import redis

REDIS = os.environ.get("REDIS_URL")


@unittest.skipUnless(REDIS, "set REDIS_URL to run")
class GatewayServesCachedPages(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        from blinkut.gateway.app import app
        self.store = f"s_{uuid.uuid4().hex[:8]}"
        # No catalog is running here: anything not served from the cache fails upstream.
        self.client = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")

    async def asyncTearDown(self):
        await self.client.aclose()
        await redis.client.delete(keys.version(self.store))
        await redis.close()

    async def put_page(self, version: str, body: str, limit: int = 5, cursor: str | None = None):
        await redis.client.set(keys.version(self.store), version)
        await redis.client.set(keys.fresh(version, keys.page_id(self.store, limit, cursor)), body, ex=30)

    async def test_fresh_page_served_by_gateway(self):
        body = '{"store_id":"%s","products":[],"next_cursor":null}' % self.store
        await self.put_page("7", body)
        r = await self.client.get(f"/api/v1/stores/{self.store}/products", params={"limit": 5})
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.headers["x-catalog-cache"], "HIT")
        self.assertIn("stale-while-revalidate", r.headers["cache-control"])
        self.assertEqual(r.text, body)
        self.assertEqual(r.headers["api-version"], "1")
        self.assertTrue(r.headers["x-correlation-id"])

    async def test_version_bump_retires_the_page(self):
        await self.put_page("7", "{}")
        await redis.client.incr(keys.version(self.store))  # a stock change
        _, _, body = await page_cache_reader.read_fresh(self.store, 5, None)
        self.assertIsNone(body)
        r = await self.client.get(f"/api/v1/stores/{self.store}/products", params={"limit": 5})
        self.assertEqual(r.status_code, 503)  # went to the (absent) catalog, not the old page

    async def test_cursor_and_limit_are_part_of_the_key(self):
        await self.put_page("1", '{"page":"a"}', limit=5, cursor="p9")
        _, _, other = await page_cache_reader.read_fresh(self.store, 5, None)
        _, _, same = await page_cache_reader.read_fresh(self.store, 5, "p9")
        self.assertIsNone(other)
        self.assertEqual(same, '{"page":"a"}')
