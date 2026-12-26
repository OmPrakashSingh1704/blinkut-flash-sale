import asyncio
import time
import unittest

from blinkut.common.db import Database, db
from blinkut.common.security import TokenService, WebhookSigner, tokens, webhook_signer
from blinkut.common.singleflight import SingleFlight

SECRET = "whsec_aiopen_r2_test"


class Singletons(unittest.TestCase):
    def test_one_instance_per_class(self):
        self.assertIs(Database(), db)
        self.assertIs(TokenService(), tokens)
        self.assertIs(WebhookSigner(), webhook_signer)


class Signatures(unittest.TestCase):
    def test_round_trip(self):
        body = b'{"id":"evt_1","type":"payment.succeeded","order_id":"ord_1"}'
        self.assertTrue(webhook_signer.verify(webhook_signer.sign(body, secret=SECRET), body, secret=SECRET))

    def test_tampered_body_rejected(self):
        header = webhook_signer.sign(b'{"a":1}', secret=SECRET)
        self.assertFalse(webhook_signer.verify(header, b'{"a":2}', secret=SECRET))

    def test_old_timestamp_rejected(self):
        header = webhook_signer.sign(b"{}", timestamp=int(time.time()) - 3600, secret=SECRET)
        self.assertFalse(webhook_signer.verify(header, b"{}", secret=SECRET))

    def test_garbage_rejected(self):
        self.assertFalse(webhook_signer.verify("nonsense", b"{}"))
        self.assertFalse(webhook_signer.verify(None, b"{}"))

    def test_jwt(self):
        self.assertEqual(tokens.verify(tokens.issue("usr_1")), "usr_1")
        self.assertIsNone(tokens.verify(tokens.issue("usr_1")[:-2] + "xx"))
        self.assertIsNone(tokens.verify(tokens.issue("usr_1", ttl_seconds=-10)))


class Stampede(unittest.IsolatedAsyncioTestCase):
    async def test_concurrent_misses_share_one_load(self):
        flight, calls = SingleFlight(), 0

        async def load():
            nonlocal calls
            calls += 1
            await asyncio.sleep(0.05)
            return "page"

        results = await asyncio.gather(*(flight.do("k", load) for _ in range(500)))
        self.assertEqual(calls, 1)
        self.assertEqual(set(results), {"page"})

    async def test_failure_reaches_every_waiter_and_is_not_cached(self):
        flight = SingleFlight()

        async def boom():
            await asyncio.sleep(0.01)
            raise RuntimeError("db down")

        results = await asyncio.gather(*(flight.do("k", boom) for _ in range(5)), return_exceptions=True)
        self.assertTrue(all(isinstance(r, RuntimeError) for r in results))
        self.assertEqual(await flight.do("k", lambda: asyncio.sleep(0, result="ok")), "ok")


if __name__ == "__main__":
    unittest.main()


class UpstreamResponseContract(unittest.TestCase):
    """The service client's response must keep the calls the saga relies on."""

    def test_raise_for_status(self):
        from blinkut.common.http import UpstreamResponse, UpstreamStatusError
        UpstreamResponse(200, b"{}", {}).raise_for_status()
        UpstreamResponse(202, b"{}", {}).raise_for_status()
        for status in (400, 409, 500, 503):
            with self.assertRaises(UpstreamStatusError) as caught:
                UpstreamResponse(status, b'{"error":"X"}', {}).raise_for_status()
            self.assertEqual(caught.exception.status, status)

    def test_every_attribute_the_services_use_exists(self):
        import re
        from pathlib import Path
        from blinkut.common.http import UpstreamResponse
        used = set()
        callers = ("checkout", "gateway", "payment_mock")  # the services that call others
        for path in (p for c in callers for p in Path("blinkut", c).glob("*.py")):
            # r = await service_client.call(...) / *_client.<method>(...) results are named r or c
            used |= set(re.findall(r"\br\.(\w+)", path.read_text(encoding="utf-8")))
        known_not_responses = {"status", "read", "headers", "items"}  # aiohttp internals in http.py
        missing = sorted(a for a in used - known_not_responses if not hasattr(UpstreamResponse(200, b"{}", {}), a))
        self.assertEqual(missing, [], f"service code uses attributes UpstreamResponse lacks: {missing}")
