"""M1: the published contracts and the auth between clients and services."""

import unittest

from fastapi.testclient import TestClient

from blinkut.checkout.app import app as checkout_app
from blinkut.common.config import settings
from blinkut.gateway.app import app as gateway_app
from blinkut.payment_mock.app import app as payment_app
from tools.export_openapi import main as export_check


class PublicContract(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spec = TestClient(gateway_app).get("/openapi.json").json()

    def op(self, method: str, path: str) -> dict:
        return self.spec["paths"][path][method]

    def test_bearer_auth_declared_on_protected_routes(self):
        self.assertEqual(self.spec["components"]["securitySchemes"]["BearerAuth"]["scheme"], "bearer")
        for method, path in [("post", "/api/v1/cart/reserve"), ("post", "/api/v1/checkout"),
                             ("get", "/api/v1/orders/{order_id}")]:
            self.assertEqual(self.op(method, path)["security"], [{"BearerAuth": []}])
        self.assertNotIn("security", self.op("get", "/api/v1/stores/{store_id}/products"))

    def test_checkout_documents_body_and_required_key(self):
        checkout = self.op("post", "/api/v1/checkout")
        self.assertIn("requestBody", checkout)
        params = {p["name"]: p for p in checkout["parameters"]}
        self.assertTrue(params["Idempotency-Key"]["required"])
        self.assertFalse(params["X-Mock-Payment"].get("required", False))
        self.assertTrue({"200", "201", "401", "404", "409", "422", "429"} <= set(checkout["responses"]))

    def test_webhook_documents_body_and_signature(self):
        hook = self.op("post", "/api/v1/payments/webhook")
        self.assertIn("order_id", hook["requestBody"]["content"]["application/json"]["schema"]["properties"])
        self.assertTrue({p["name"]: p for p in hook["parameters"]}["X-Signature"]["required"])

    def test_reserve_documents_real_status_codes(self):
        responses = self.op("post", "/api/v1/cart/reserve")["responses"]
        self.assertTrue({"201", "400", "401", "404", "409", "429", "503"} <= set(responses))
        self.assertIn("Retry-After", responses["429"]["headers"])
        self.assertNotIn("200", responses)

    def test_no_misleading_default_validation_error(self):
        for path, ops in self.spec["paths"].items():
            for method, op in ops.items():
                if "422" in op["responses"]:
                    self.assertNotEqual(op["responses"]["422"]["description"], "Validation Error", f"{method} {path}")

    def test_missing_headers_get_specific_codes(self):
        client = TestClient(gateway_app)
        token_free = client.post("/api/v1/payments/webhook", json={})
        self.assertEqual((token_free.status_code, token_free.json()["error"]), (401, "INVALID_SIGNATURE"))

    def test_exported_specs_are_current(self):
        self.assertEqual(export_check(check=True), 0, "run: python -m tools.export_openapi")


class InternalAuth(unittest.TestCase):
    def test_every_internal_route_needs_the_token(self):
        client = TestClient(checkout_app)
        for method, path in [("get", "/orders/x"), ("post", "/checkout")]:
            r = client.request(method, path, headers={"x-user-id": "someone"}, json={"reservation_id": "r"})
            self.assertEqual((r.status_code, r.json()["error"]), (401, "UNAUTHORIZED_SERVICE"), path)
        wrong = client.get("/orders/x", headers={"x-internal-token": "wrong", "x-user-id": "u"})
        self.assertEqual(wrong.status_code, 401)
        odd = client.get("/orders/x", headers={"x-internal-token": "tökén".encode("latin-1")})
        self.assertEqual(odd.status_code, 401)

    def test_internal_specs_declare_the_token(self):
        spec = TestClient(checkout_app).get("/openapi.json").json()
        self.assertEqual(spec["components"]["securitySchemes"]["InternalToken"]["name"], "x-internal-token")
        self.assertEqual(spec["paths"]["/orders/{order_id}"]["get"]["security"], [{"InternalToken": []}])
        self.assertNotIn("security", spec["paths"]["/payments/webhook"]["post"])

    def test_open_paths_stay_open(self):
        client = TestClient(checkout_app)
        self.assertEqual(client.get("/healthz").status_code, 200)
        self.assertEqual(client.get("/openapi.json").status_code, 200)

    def test_webhook_uses_its_signature_not_the_token(self):
        r = TestClient(checkout_app).post("/payments/webhook", content=b"{}",
                                          headers={"content-type": "application/json"})
        self.assertEqual((r.status_code, r.json()["error"]), (401, "INVALID_SIGNATURE"))

    def test_token_lets_a_service_through(self):
        client = TestClient(payment_app)
        self.assertEqual(client.post("/refunds", json={"order_id": "o1"}).status_code, 401)
        ok = client.post("/refunds", json={"order_id": "o1"}, headers={"x-internal-token": settings.internal_token})
        self.assertEqual((ok.status_code, ok.json()["refund_id"]), (200, "rfd_o1"))


if __name__ == "__main__":
    unittest.main()


class QueueTimeShedding(unittest.TestCase):
    """The edge proxy stamps arrival time; the gateway sheds what queued too long."""

    def setUp(self):
        self.client = TestClient(gateway_app)
        self.now_ms = lambda: int(__import__("time").time() * 1000)

    def test_request_that_waited_too_long_is_shed_with_retry_after(self):
        stale = self.now_ms() - settings.shed_queue_ms - 1000
        r = self.client.post("/api/v1/cart/reserve", headers={"x-request-start": f"t={stale}"},
                             json={"store_id": "s", "product_id": "p", "qty": 1})
        self.assertEqual(r.status_code, 429)
        self.assertEqual(r.json()["error"], "OVERLOADED")
        self.assertIn(int(r.headers["retry-after"]), range(2, 7))

    def test_shed_clients_are_told_different_retry_times(self):
        """A crowd refused together must not come back together (a retry storm)."""
        stale = self.now_ms() - settings.shed_queue_ms - 1000
        waits = {self.client.post("/api/v1/cart/reserve", headers={"x-request-start": f"t={stale}"},
                                  json={"store_id": "s", "product_id": "p", "qty": 1}).headers["retry-after"]
                 for _ in range(40)}
        self.assertGreaterEqual(len(waits), 3)

    def test_fresh_or_missing_stamp_is_served(self):
        for headers in ({"x-request-start": f"t={self.now_ms()}"}, {}, {"x-request-start": "garbage"}):
            r = self.client.post("/api/v1/cart/reserve", headers=headers,
                                 json={"store_id": "s", "product_id": "p", "qty": 1})
            self.assertEqual(r.status_code, 401, headers)  # reached auth, not shed

    def test_checkout_and_webhook_are_never_shed(self):
        stale = self.now_ms() - 60_000
        for path in ("/api/v1/checkout", "/api/checkout", "/api/v1/payments/webhook", "/api/payments/webhook"):
            r = self.client.post(path, headers={"x-request-start": f"t={stale}"}, json={})
            self.assertNotEqual(r.status_code, 429, path)

    def test_health_is_never_shed(self):
        stale = self.now_ms() - 60_000
        self.assertEqual(self.client.get("/healthz", headers={"x-request-start": f"t={stale}"}).status_code, 200)
