"""Flash-sale load test.

    locust -f loadtest/locustfile.py --headless -u 2000 -r 200 -t 2m --host https://<your-app>

Seeds one item through /api/eval/setup, then every simulated buyer hammers
/api/cart/reserve and checks out what it gets. At the end it prints requests per
second, p95, error rate and the oversell count (successful reservations minus stock).
Env: STOCK (default 500), STORE_ID, PRODUCT_ID, EVAL_USERS (default 2000).
"""

import itertools
import os
import uuid

import requests
from locust import HttpUser, between, events, task

STOCK = int(os.environ.get("STOCK", 500))
STORE_ID = os.environ.get("STORE_ID", "store_1")
PRODUCT_ID = os.environ.get("PRODUCT_ID", f"flash_{uuid.uuid4().hex[:6]}")
_tokens: list[str] = []
_next = itertools.count()


@events.test_start.add_listener
def seed(environment, **_):
    r = requests.post(f"{environment.host}/api/eval/setup", timeout=60, json={
        "store_id": STORE_ID, "product_id": PRODUCT_ID, "stock": STOCK,
        "users": int(os.environ.get("EVAL_USERS", 2000))})
    r.raise_for_status()
    _tokens.extend(u["token"] for u in r.json()["users"])
    print(f"seeded {STORE_ID}/{PRODUCT_ID} with {STOCK} units and {len(_tokens)} users")


class Buyer(HttpUser):
    wait_time = between(0.05, 0.2)

    def on_start(self):
        self.token = _tokens[next(_next) % len(_tokens)]
        self.headers = {"Authorization": f"Bearer {self.token}"}
        self.done = False

    @task
    def buy(self):
        if self.done:
            self.client.get(f"/api/stores/{STORE_ID}/products", name="catalog")
            return
        with self.client.post("/api/cart/reserve", headers=self.headers, catch_response=True, name="reserve",
                              json={"store_id": STORE_ID, "product_id": PRODUCT_ID, "qty": 1}) as r:
            if r.status_code in (409, 429):
                r.success()  # sold out and shed load are correct answers, not errors
                events.request.fire(request_type="RESULT", name=f"reserve {r.status_code}", response_time=0,
                                    response_length=0, exception=None, context={})
                if r.status_code == 409:
                    self.done = True
                return
            if r.status_code != 201:
                r.failure(f"unexpected {r.status_code}")
                return
            events.request.fire(request_type="RESULT", name="reserve ok", response_time=0,
                                response_length=0, exception=None, context={})
            reservation_id = r.json()["reservation_id"]
        self.done = True
        self.client.post("/api/checkout", name="checkout", json={"reservation_id": reservation_id},
                         headers={**self.headers, "Idempotency-Key": str(uuid.uuid4())})


@events.quitting.add_listener
def report(environment, **_):
    stats = environment.stats
    total = stats.total
    ok = stats.get("reserve ok", "RESULT").num_requests
    print("\n=== flash sale result ===")
    print(f"requests/s      {total.total_rps:.1f}")
    print(f"p95 latency     {total.get_response_time_percentile(0.95):.0f} ms")
    print(f"error rate      {total.fail_ratio * 100:.2f}%")
    print(f"reserved        {ok} of {STOCK} units")
    print(f"oversell count  {max(0, ok - STOCK)}")
    if ok > STOCK:
        environment.process_exit_code = 1
