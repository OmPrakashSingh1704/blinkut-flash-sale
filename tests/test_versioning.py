import os
import unittest

os.environ.pop("EVAL_ENABLED", None)

from fastapi.testclient import TestClient  # noqa: E402

from blinkut.common.consumer import StreamConsumer  # noqa: E402
from blinkut.common.events import UnsupportedEventVersion, check_version, make_event  # noqa: E402
from blinkut.gateway.app import app  # noqa: E402

PAIRS = [("GET", "/stores/{store_id}/products"), ("POST", "/cart/reserve"), ("POST", "/checkout"),
         ("GET", "/orders/{order_id}"), ("POST", "/payments/webhook"), ("POST", "/eval/setup")]


class ApiVersioning(unittest.TestCase):
    def setUp(self):
        self.client = TestClient(app)

    def test_every_route_served_versioned_and_as_alias(self):
        paths = self.client.get("/openapi.json").json()["paths"]
        served = {(m.upper(), path) for path, ops in paths.items() for m in ops}
        for method, path in PAIRS:
            self.assertIn((method, "/api/v1" + path), served)
            self.assertIn((method, "/api" + path), served)

    def test_both_paths_reach_the_same_handler(self):
        # eval setup is off here, so both answer with our own 404 code, not a missing route
        for path in ("/api/eval/setup", "/api/v1/eval/setup"):
            r = self.client.post(path, json={"store_id": "s", "product_id": "p", "stock": 1})
            self.assertEqual(r.status_code, 404)
            self.assertEqual(r.json()["error"], "NOT_FOUND")
            self.assertEqual(r.headers["api-version"], "1")

    def test_unsupported_version_rejected(self):
        r = self.client.post("/api/v1/eval/setup", headers={"API-Version": "2"},
                             json={"store_id": "s", "product_id": "p", "stock": 1})
        self.assertEqual(r.status_code, 400)
        self.assertEqual(r.json()["error"], "UNSUPPORTED_API_VERSION")
        ok = self.client.post("/api/v1/eval/setup", headers={"API-Version": "1"},
                              json={"store_id": "s", "product_id": "p", "stock": 1})
        self.assertEqual(ok.json()["error"], "NOT_FOUND")

    def test_openapi_reports_version(self):
        self.assertEqual(self.client.get("/openapi.json").json()["info"]["version"], "1.0.0")


class Probe(StreamConsumer):
    stream, group, schema = "probe", "probe", "probe"


class EventVersioning(unittest.IsolatedAsyncioTestCase):
    def test_current_version_accepted(self):
        check_version(make_event("x", "k", {}))

    async def test_unknown_version_refused_before_any_work(self):
        event = {**make_event("x", "k", {}), "schema_version": 2}
        with self.assertRaises(UnsupportedEventVersion):
            await Probe().handle(event)


if __name__ == "__main__":
    unittest.main()
