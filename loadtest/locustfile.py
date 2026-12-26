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

import gevent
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


def _retry_after(r) -> float:
    try:
        return min(float(r.headers.get("Retry-After") or 1), 30)
    except ValueError:
        return 1.0


def _shed_or_check(r, *ok: int) -> float:
    """429 with Retry-After is the system shedding load on purpose: count it, don't fail it.
    Returns how long a well-behaved client waits before trying again."""
    if r.status_code == 429:
        r.success()
        _outcome("shed 429")
        return _retry_after(r)
    if r.status_code not in ok:
        r.failure(f"unexpected {r.status_code}")
    return 0.0


class Buyer(FastHttpUser):
    wait_time = between(0.05, 0.2)

    def on_start(self):
        self.headers = {"Authorization": f"Bearer {_tokens[next(_next) % len(_tokens)]}"}
        self.done = False

    @task
    def buy(self):
        if self.done:
            with self.client.get(f"/api/stores/{STORE_ID}/products?limit=50", name="GET products",
                                 catch_response=True) as r:
                backoff = _shed_or_check(r, 200)
            gevent.sleep(backoff)  # honour Retry-After like a real client
            return

        reservation_id, backoff = None, 0.0
        with self.client.post("/api/cart/reserve", headers=self.headers, catch_response=True,
                              name="POST reserve",
                              json={"store_id": STORE_ID, "product_id": PRODUCT_ID, "qty": 1}) as r:
            if r.status_code == 201:
                _outcome("reserve 201")
                reservation_id = r.json()["reservation_id"]
            elif r.status_code == 409:
                r.success()  # sold out is a correct answer, not an error
                _outcome("reserve 409")
                self.done = True
            elif r.status_code == 429:
                r.success()  # shed on purpose
                _outcome("reserve 429")
                backoff = _retry_after(r)
            else:
                r.failure(f"unexpected {r.status_code}")
        if reservation_id is None:
            gevent.sleep(backoff)
            return

        self.done = True
        key = str(uuid.uuid4())  # one key per purchase, reused on retries, so a retry can't double-order
        for _ in range(5):
            with self.client.post("/api/checkout", name="POST checkout", catch_response=True,
                                  json={"reservation_id": reservation_id},
                                  headers={**self.headers, "Idempotency-Key": key}) as c:
                backoff = _shed_or_check(c, 200, 201)
            if not backoff:
                return
            gevent.sleep(backoff)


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
        f"shed elsewhere    {outcomes['shed 429']} (429 on product list or checkout)",
        f"item              {STORE_ID}/{PRODUCT_ID}, {STOCK} units "
        "(201s can exceed stock: a failed payment releases its unit for the next buyer)",
        "oversell          check with loadtest/verify_oversell.sql",
    ]
    print("\n".join(lines))
