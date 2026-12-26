"""Flash-sale load test.

    locust -f loadtest/locustfile.py --headless -u 2000 -r 200 -t 2m --host https://<your-app>

Seeds one item through /api/eval/setup, then every simulated buyer hammers
/api/cart/reserve until it gets a unit or the item sells out, checks out what it
got, and from then on browses the store's product list (the read path).

At the end it prints requests per second, p95 and error rate over real HTTP
requests only, and the reserve outcomes. Oversell is checked against the
database with loadtest/verify_oversell.sql (psql -v store=... -v product=...).
Env: STOCK (default 500), STORE_ID, PRODUCT_ID, EVAL_USERS (default 2000).
"""

import itertools
import os
import uuid
from collections import Counter

import requests
from locust import between, events, task
from locust.contrib.fasthttp import FastHttpUser
from locust.stats import StatsEntry

STOCK = int(os.environ.get("STOCK", 500))
STORE_ID = os.environ.get("STORE_ID", "store_1")
PRODUCT_ID = os.environ.get("PRODUCT_ID", f"flash_{uuid.uuid4().hex[:6]}")
OUTCOME = "OUTCOME"  # marker entries for reserve results; excluded from latency and throughput
_tokens: list[str] = []
_next = itertools.count()


@events.test_start.add_listener
def seed(environment, **_):
    if _tokens:
        return
    r = requests.post(f"{environment.host}/api/eval/setup", timeout=120, json={
        "store_id": STORE_ID, "product_id": PRODUCT_ID, "stock": STOCK,
        "users": int(os.environ.get("EVAL_USERS", 2000))})
    r.raise_for_status()
    _tokens.extend(u["token"] for u in r.json()["users"])
    print(f"seeded {STORE_ID}/{PRODUCT_ID} with {STOCK} units and {len(_tokens)} users")


def _outcome(name: str) -> None:
    events.request.fire(request_type=OUTCOME, name=name, response_time=0, response_length=0,
                        exception=None, context={})


class Buyer(FastHttpUser):
    wait_time = between(0.05, 0.2)

    def on_start(self):
        self.headers = {"Authorization": f"Bearer {_tokens[next(_next) % len(_tokens)]}"}
        self.done = False

    @task
    def buy(self):
        if self.done:
            self.client.get(f"/api/stores/{STORE_ID}/products?limit=50", name="GET products")
            return
        with self.client.post("/api/cart/reserve", headers=self.headers, catch_response=True,
                              name="POST reserve",
                              json={"store_id": STORE_ID, "product_id": PRODUCT_ID, "qty": 1}) as r:
            if r.status_code in (409, 429):
                r.success()  # sold out and load shedding are correct answers, not errors
                _outcome(f"reserve {r.status_code}")
                self.done = r.status_code == 409
                return
            if r.status_code != 201:
                r.failure(f"unexpected {r.status_code}")
                return
            _outcome("reserve 201")
            reservation_id = r.json()["reservation_id"]
        self.done = True
        with self.client.post("/api/checkout", name="POST checkout", catch_response=True,
                              json={"reservation_id": reservation_id},
                              headers={**self.headers, "Idempotency-Key": str(uuid.uuid4())}) as c:
            if c.status_code not in (200, 201):
                c.failure(f"unexpected {c.status_code}")


def _real(stats) -> StatsEntry:
    total = StatsEntry(stats, "real", "", use_response_times_cache=False)
    for entry in stats.entries.values():
        if entry.method != OUTCOME:
            total.extend(entry)
    return total


@events.quitting.add_listener
def report(environment, **_):
    stats = environment.stats
    real = _real(stats)
    outcomes = Counter({e.name: e.num_requests for e in stats.entries.values() if e.method == OUTCOME})
    reserve = stats.get("POST reserve", "POST")
    lines = [
        "",
        "=== flash sale result ===",
        f"requests          {real.num_requests} ({real.total_rps:.1f}/s)",
        f"p50 / p95 / p99   {real.get_response_time_percentile(0.5):.0f} / "
        f"{real.get_response_time_percentile(0.95):.0f} / {real.get_response_time_percentile(0.99):.0f} ms",
        f"reserve p95       {reserve.get_response_time_percentile(0.95):.0f} ms over {reserve.num_requests} calls",
        f"error rate        {real.fail_ratio * 100:.2f}% ({real.num_failures} unexpected responses)",
        f"reserve outcomes  201={outcomes['reserve 201']}  409={outcomes['reserve 409']}  429={outcomes['reserve 429']}",
        f"item              {STORE_ID}/{PRODUCT_ID}, {STOCK} units "
        "(201s can exceed stock: a failed payment releases its unit for the next buyer)",
        "oversell          check with loadtest/verify_oversell.sql",
    ]
    print("\n".join(lines))
