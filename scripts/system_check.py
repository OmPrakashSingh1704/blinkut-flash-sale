"""End-to-end check of a running deployment, through the public API only.

    python scripts/system_check.py --base-url http://localhost:3000 [--fast]

Without --fast it runs the checks that are safe against any deployment.
--fast adds the time-based checks (payment timeout, hold expiry, waiting room),
which assume the short timeouts in docker-compose.check.yml.

Exits 1 if any check fails.
"""

import argparse
import asyncio
import hashlib
import hmac
import json
import sys
import time
import uuid

import httpx

STORE = "check_store"


class CheckFailed(AssertionError):
    pass


def expect(condition: bool, message: str) -> None:
    if not condition:
        raise CheckFailed(message)


class SystemCheck:
    def __init__(self, base_url: str, webhook_secret: str, fast: bool):
        self.base = base_url.rstrip("/")
        self.secret = webhook_secret
        self.fast = fast
        self.http = httpx.AsyncClient(base_url=self.base, timeout=15)
        self.results: list[tuple[str, bool, str]] = []

    # ---- helpers --------------------------------------------------------------

    async def setup(self, stock: int, users: int) -> tuple[str, list[dict]]:
        product = f"chk_{uuid.uuid4().hex[:8]}"
        r = await self.http.post("/api/eval/setup", json={"store_id": STORE, "product_id": product,
                                                          "stock": stock, "users": users})
        expect(r.status_code == 200, f"eval setup returned {r.status_code}: {r.text[:200]}")
        return product, r.json()["users"]

    @staticmethod
    def auth(user: dict, **extra) -> dict:
        return {"Authorization": f"Bearer {user['token']}", **extra}

    async def reserve(self, user: dict, product: str, qty: int = 1, retry_429: bool = True) -> httpx.Response:
        for _ in range(30):
            r = await self.http.post("/api/cart/reserve", headers=self.auth(user),
                                     json={"store_id": STORE, "product_id": product, "qty": qty})
            if r.status_code != 429 or not retry_429:
                return r
            expect("retry-after" in r.headers, "429 without Retry-After")
            await asyncio.sleep(float(r.headers["retry-after"]))
        return r

    async def checkout(self, user: dict, reservation_id: str, key: str | None = None, mock: str = "succeed"):
        headers = self.auth(user, **({"Idempotency-Key": key} if key else {}), **{"X-Mock-Payment": mock})
        return await self.http.post("/api/checkout", headers=headers, json={"reservation_id": reservation_id})

    async def wait_order(self, user: dict, order_id: str, done: set[str], seconds: float = 20) -> dict:
        deadline = time.monotonic() + seconds
        while True:
            order = (await self.http.get(f"/api/orders/{order_id}", headers=self.auth(user))).json()
            if order.get("status") in done or time.monotonic() > deadline:
                return order
            await asyncio.sleep(0.5)

    async def available(self, product: str) -> int | None:
        page = (await self.http.get(f"/api/stores/{STORE}/products", params={"limit": 200})).json()
        for p in page.get("products", []):
            if p["product_id"] == product:
                return p["available"]
        return None

    async def wait_available(self, product: str, value: int, seconds: float = 8) -> int | None:
        deadline = time.monotonic() + seconds
        while True:
            current = await self.available(product)
            if current == value or time.monotonic() > deadline:
                return current
            await asyncio.sleep(0.3)

    def signed(self, payload: dict) -> tuple[bytes, dict]:
        raw = json.dumps(payload).encode()
        t = int(time.time())
        v1 = hmac.new(self.secret.encode(), f"{t}.".encode() + raw, hashlib.sha256).hexdigest()
        return raw, {"content-type": "application/json", "X-Signature": f"t={t},v1={v1}"}

    # ---- checks ---------------------------------------------------------------

    async def check_health_and_versioning(self):
        r = await self.http.get("/healthz")
        expect(r.status_code == 200, f"/healthz returned {r.status_code}")
        r = await self.http.get(f"/api/v1/stores/{STORE}/products")
        expect(r.status_code == 200 and r.headers.get("api-version") == "1", "v1 route or API-Version header missing")
        r = await self.http.get(f"/api/stores/{STORE}/products", headers={"API-Version": "2"})
        expect(r.status_code == 400 and r.json()["error"] == "UNSUPPORTED_API_VERSION", "API-Version 2 not refused")
        return "v1 and alias served, API-Version enforced"

    async def check_zero_oversell(self):
        product, users = await self.setup(stock=5, users=40)
        # The catalog shows 0 for an item it has had no events for, so first see the 5 arrive.
        seen = await self.wait_available(product, 5)
        expect(seen == 5, f"catalog never showed the 5 seeded units (saw {seen}): are events flowing?")
        responses = await asyncio.gather(*(self.reserve(u, product) for u in users))
        codes = [r.status_code for r in responses]
        expect(codes.count(201) == 5, f"expected exactly 5 reservations, got {codes.count(201)}")
        expect(set(codes) <= {201, 409}, f"unexpected statuses {sorted(set(codes))}")
        sold_out = next(r.json() for r in responses if r.status_code == 409)
        expect(isinstance(sold_out.get("alternatives"), list), f"409 without alternatives: {sold_out}")
        expect(await self.wait_available(product, 0) == 0, "catalog never showed 0 available")
        return "40 buyers, 5 units: 5 reserved, 35 sold out; catalog read model caught up"

    async def check_live_sale(self):
        """The war room's data (rebuilt every 3 s from Redis) and its page."""
        deadline, snap = time.monotonic() + 15, None
        while time.monotonic() < deadline:
            r = await self.http.get("/api/v1/live")
            if r.status_code == 200:
                snap = r.json()
                if any(s["id"] == STORE for s in snap.get("stores", [])):
                    break
            await asyncio.sleep(1)
        expect(snap is not None, "GET /api/v1/live never returned a snapshot")
        for key in ("totals", "stores", "hot", "transfers", "restock"):
            expect(key in snap, f"snapshot without {key}")
        page = await self.http.get("/warroom")
        expect(page.status_code == 200 and "war room" in page.text, f"/warroom returned {page.status_code}")
        return (f"sale {snap['sale']!r}: {snap['totals']['stores']} stores, {snap['totals']['units_left']} units left; "
                "war room page served")

    async def check_cache(self):
        await self.http.get(f"/api/stores/{STORE}/products")
        r = await self.http.get(f"/api/stores/{STORE}/products")
        ours, cdn = r.headers.get("x-catalog-cache"), r.headers.get("x-cache", "")  # x-cache is set by a CDN, if any
        from_cdn = cdn.startswith(("Hit from cloudfront", "RefreshHit"))
        expect(ours in ("HIT", "STALE") or from_cdn, f"second read was not cached (ours={ours}, cdn={cdn or '-'})")
        page = (await self.http.get(f"/api/stores/{STORE}/products", params={"limit": 1})).json()
        expect(len(page["products"]) <= 1 and "next_cursor" in page, "pagination broken")
        where = f"CDN ({cdn})" if from_cdn else f"Redis ({ours})"
        return f"second read served from cache: {where}; pagination works"

    async def check_checkout_saga(self):
        product, users = await self.setup(stock=3, users=2)
        buyer, other = users
        res = (await self.reserve(buyer, product)).json()["reservation_id"]
        key = str(uuid.uuid4())
        first = await self.checkout(buyer, res, key)
        again = await self.checkout(buyer, res, key)
        expect(first.status_code == 201, f"checkout returned {first.status_code}: {first.text[:200]}")
        expect(again.status_code == 200 and again.json()["id"] == first.json()["id"], "retry did not return the same order")
        no_key = await self.checkout(buyer, res)
        expect(no_key.status_code == 400 and no_key.json()["error"] == "IDEMPOTENCY_KEY_REQUIRED", "missing key not refused")
        order_id = first.json()["id"]
        hidden = await self.http.get(f"/api/orders/{order_id}", headers=self.auth(other))
        expect(hidden.status_code == 404, "another user could read the order")
        order = await self.wait_order(buyer, order_id, {"CONFIRMED", "CANCELLED"})
        expect(order["status"] == "CONFIRMED", f"order ended {order['status']} ({order.get('failure_reason')})")
        return "201 then same order on retry, key required, orders private, CONFIRMED despite duplicate webhooks"

    async def check_failed_payment_compensates(self):
        product, (buyer,) = await self.setup(stock=1, users=1)
        res = (await self.reserve(buyer, product)).json()["reservation_id"]
        order = (await self.checkout(buyer, res, str(uuid.uuid4()), mock="fail")).json()
        order = await self.wait_order(buyer, order["id"], {"CANCELLED", "CONFIRMED"})
        expect(order["status"] == "CANCELLED" and order["failure_reason"] == "PAYMENT_FAILED", f"got {order}")
        again = await self.reserve(buyer, product)
        expect(again.status_code == 201, "the unit did not come back after the failed payment")
        return "failed payment cancelled the order and released the unit"

    async def check_webhooks(self):
        product, (buyer,) = await self.setup(stock=1, users=1)
        res = (await self.reserve(buyer, product)).json()["reservation_id"]
        order = (await self.checkout(buyer, res, str(uuid.uuid4()), mock="drop")).json()
        event = {"id": f"evt_{uuid.uuid4().hex}", "type": "payment.succeeded", "order_id": order["id"]}
        raw, headers = self.signed(event)
        first = await self.http.post("/api/payments/webhook", content=raw, headers=headers)
        second = await self.http.post("/api/payments/webhook", content=raw, headers=headers)
        expect(first.status_code == 200 and first.json() == {"received": True, "duplicate": False}, f"first: {first.text}")
        expect(second.json().get("duplicate") is True, "repeat delivery not recognised")
        forged = await self.http.post("/api/payments/webhook", content=raw,
                                      headers={**headers, "X-Signature": "t=1,v1=00"})
        expect(forged.status_code == 401, "forged signature accepted")
        final = await self.wait_order(buyer, order["id"], {"CONFIRMED"})
        expect(final["status"] == "CONFIRMED", f"signed webhook did not confirm: {final['status']}")
        return "signed webhook confirmed the order, repeat ignored, forgery refused"

    async def check_rate_limit(self):
        product, (user,) = await self.setup(stock=500, users=1)
        burst = await asyncio.gather(*(self.reserve(user, product, retry_429=False) for _ in range(30)))
        limited = [r for r in burst if r.status_code == 429]
        expect(limited, "30 instant requests from one user were never limited")
        expect(all("retry-after" in r.headers for r in limited), "429 without Retry-After")
        return f"{len(limited)} of 30 rapid requests got 429 with Retry-After"

    async def check_waiting_room(self):
        product, users = await self.setup(stock=500, users=60)
        burst = await asyncio.gather(*(self.reserve(u, product, retry_429=False) for u in users))
        shed = [r for r in burst if r.status_code == 429 and "waiting_room" in r.json().get("message", "")]
        expect(shed, "60 buyers at once never hit the waiting room (limit 20/s in the check config)")
        return f"{len(shed)} of 60 simultaneous buyers held back by the waiting room"

    async def check_payment_timeout(self):
        product, (buyer,) = await self.setup(stock=1, users=1)
        res = (await self.reserve(buyer, product)).json()["reservation_id"]
        order = (await self.checkout(buyer, res, str(uuid.uuid4()), mock="drop")).json()
        final = await self.wait_order(buyer, order["id"], {"CANCELLED", "CONFIRMED"}, seconds=20)
        expect(final["status"] == "CANCELLED" and final["failure_reason"] == "PAYMENT_TIMEOUT", f"got {final}")
        raw, headers = self.signed({"id": f"evt_{uuid.uuid4().hex}", "type": "payment.succeeded",
                                    "order_id": order["id"]})
        late = await self.http.post("/api/payments/webhook", content=raw, headers=headers)
        expect(late.status_code == 200, "late webhook rejected")
        after = (await self.http.get(f"/api/orders/{order['id']}", headers=self.auth(buyer))).json()
        expect(after["status"] == "CANCELLED", "a late payment revived a cancelled order")
        expect((await self.reserve(buyer, product)).status_code == 201, "unit not released after timeout")
        return "no webhook: cancelled with PAYMENT_TIMEOUT, unit released; late payment did not revive it"

    async def check_hold_expiry(self):
        product, (a, b) = await self.setup(stock=1, users=2)
        expect((await self.reserve(a, product)).status_code == 201, "first hold failed")
        expect((await self.reserve(b, product)).status_code == 409, "second buyer got a unit that was held")
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            await asyncio.sleep(1)
            if (await self.reserve(b, product)).status_code == 201:
                return "unpaid hold expired and the unit went to the next buyer"
        raise CheckFailed("the expired hold was never released")

    # ---- runner ---------------------------------------------------------------

    async def run(self) -> bool:
        checks = [self.check_health_and_versioning, self.check_zero_oversell, self.check_live_sale, self.check_cache,
                  self.check_checkout_saga, self.check_failed_payment_compensates, self.check_webhooks]
        if self.fast:
            checks += [self.check_rate_limit, self.check_waiting_room, self.check_payment_timeout,
                       self.check_hold_expiry]
        for check in checks:
            name = check.__name__.removeprefix("check_").replace("_", " ")
            try:
                detail = await check()
                self.results.append((name, True, detail))
                print(f"PASS  {name}: {detail}", flush=True)
            except Exception as err:
                self.results.append((name, False, str(err)))
                print(f"FAIL  {name}: {type(err).__name__}: {err}", flush=True)
        await self.http.aclose()
        failed = [r for r in self.results if not r[1]]
        print(f"\n{len(self.results) - len(failed)} passed, {len(failed)} failed")
        return not failed


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--base-url", default="http://localhost:3000")
    parser.add_argument("--webhook-secret", default="whsec_aiopen_r2_test")
    parser.add_argument("--fast", action="store_true", help="also run time-based checks (needs the check config)")
    args = parser.parse_args()
    return 0 if asyncio.run(SystemCheck(args.base_url, args.webhook_secret, args.fast).run()) else 1


if __name__ == "__main__":
    sys.exit(main())
