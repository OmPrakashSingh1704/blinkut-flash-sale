"""Flash-sale load test.

    locust -f loadtest/locustfile.py --headless -u 2000 -r 200 -t 2m --host https://<your-app>

Seeds one item through /api/eval/setup, then every simulated buyer hammers
/api/cart/reserve until it gets a unit or the item sells out, checks out what it
got, and from then on browses the store's product list (the read path).

At the end it prints requests per second, p95 and error rate over real HTTP
requests only, and the reserve outcomes. Oversell is checked against the
database with loadtest/verify_oversell.sql (psql -v store=... -v product=...).
Env: STOCK (default 500), STORE_ID, PRODUCT_ID, EVAL_USERS (default 2000).

Several load machines: seed once with loadtest/aws_loadgen.sh (it writes the
item and the buyers' tokens to a file), then each machine runs with
TOKENS_FILE=<that file> and its own TOKEN_OFFSET / TOKEN_COUNT, so no machine
resets the stock or shares a buyer with another.
"""

import json

import itertools
import os
import random
import uuid
from collections import Counter

import gevent
import requests
from locust import between, events, task
from locust.contrib.fasthttp import FastHttpUser
from locust.stats import StatsEntry

STOCK = int(os.environ.get("STOCK", 500))
# CheckoutBuyer: ask to be moved to the nearest store when the item is sold out at the chosen one.
NEAREST = os.environ.get("NEAREST", "") == "1"
STORE_ID = os.environ.get("STORE_ID", "store_1")
PRODUCT_ID = os.environ.get("PRODUCT_ID", f"flash_{uuid.uuid4().hex[:6]}")
OUTCOME = "OUTCOME"  # marker entries for reserve results; excluded from latency and throughput
_tokens: list[str] = []
_next = itertools.count()
_wide: dict = {}  # stores and products of the many-item scenario (loadtest/seed_catalog.py)


@events.test_start.add_listener
def seed(environment, **_):
    global STORE_ID, PRODUCT_ID
    if _tokens:
        return
    if os.environ.get("TOKENS_FILE"):
        with open(os.environ["TOKENS_FILE"], encoding="utf-8") as f:
            seeded = json.load(f)
        STORE_ID, PRODUCT_ID = seeded["store_id"], seeded["product_id"]
        if seeded.get("scenario") == "wide":
            _wide.update(seeded)
        start = int(os.environ.get("TOKEN_OFFSET", 0))
        count = int(os.environ.get("TOKEN_COUNT", len(seeded["users"])))
        _tokens.extend(u["token"] for u in seeded["users"][start:start + count])
        print(f"using {STORE_ID}/{PRODUCT_ID}, buyers {start}..{start + len(_tokens) - 1}")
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


class WideBuyer(FastHttpUser):
    """The brief's sale: many stores and products, a few units each. Each buyer keeps
    shopping: opens a store's product page, reserves something the page shows in stock,
    checks out, and polls the order until it settles. Far more of this reaches the
    server than one hot item: hundreds of distinct pages, reserves spread over many
    stock rows, and order reads, which are private and never cached.

    Run with the class name: locust -f loadtest/locustfile.py WideBuyer ..."""
    wait_time = between(0.05, 0.2)

    def on_start(self):
        self.headers = {"Authorization": f"Bearer {_tokens[next(_next) % len(_tokens)]}"}

    @task
    def shop(self):
        store = random.choice(_wide["stores"])
        in_stock: list[str] = []
        with self.client.get(f"/api/stores/{store}/products?limit=50", name="GET products",
                             catch_response=True) as r:
            backoff = _shed_or_check(r, 200)
            if r.status_code == 200:
                in_stock = [p["product_id"] for p in r.json()["products"] if p.get("in_stock")]
        if backoff or not in_stock:  # shed, or this store is sold out: try another
            gevent.sleep(backoff)
            return

        with self.client.post("/api/cart/reserve", headers=self.headers, catch_response=True, name="POST reserve",
                              json={"store_id": store, "product_id": random.choice(in_stock), "qty": 1}) as r:
            if r.status_code == 201:
                _outcome("reserve 201")
                reservation_id = r.json()["reservation_id"]
            else:
                if r.status_code == 409:
                    r.success()  # the page was a moment old: sold out is a correct answer
                    _outcome("reserve 409")
                elif r.status_code == 429:
                    r.success()
                    _outcome("reserve 429")
                    gevent.sleep(_retry_after(r))
                else:
                    r.failure(f"unexpected {r.status_code}")
                return

        key, order_id = str(uuid.uuid4()), None
        for _ in range(5):
            with self.client.post("/api/checkout", name="POST checkout", catch_response=True,
                                  json={"reservation_id": reservation_id},
                                  headers={**self.headers, "Idempotency-Key": key}) as c:
                backoff = _shed_or_check(c, 200, 201)
                if c.status_code in (200, 201):
                    order_id = c.json()["id"]
            if not backoff:
                break
            gevent.sleep(backoff)
        for _ in range(6):  # the payment webhook lands 0.5-3 s later
            if order_id is None:
                break
            gevent.sleep(1)
            with self.client.get(f"/api/orders/{order_id}", headers=self.headers, name="GET order",
                                 catch_response=True) as o:
                _shed_or_check(o, 200)
                if o.status_code == 200 and o.json()["status"] in ("CONFIRMED", "CANCELLED"):
                    _outcome(f"order {o.json()['status']}")
                    break


class CheckoutBuyer(FastHttpUser):
    """Checkout at full rate: the step that fell over at 3,000 requests/s last year.
    Seed far more stock than the run can sell (seed_catalog.py --stock 300), so every
    reserve succeeds and every buyer goes straight to checkout, again and again.

    Run with the class name: locust -f loadtest/locustfile.py CheckoutBuyer ..."""
    wait_time = between(0.05, 0.2)

    def on_start(self):
        self.headers = {"Authorization": f"Bearer {_tokens[next(_next) % len(_tokens)]}"}

    @task
    def buy(self):
        item = {"store_id": random.choice(_wide["stores"]), "product_id": random.choice(_wide["products"]), "qty": 1}
        if NEAREST:
            item["nearest_if_sold_out"] = True
        with self.client.post("/api/cart/reserve", headers=self.headers, json=item, name="POST reserve",
                              catch_response=True) as r:
            if r.status_code == 201:
                body = r.json()
                _outcome("reserve 201 (nearby store)" if body.get("instead_of") else "reserve 201")
                reservation_id = body["reservation_id"]
            else:
                if r.status_code in (409, 429):
                    r.success()
                    _outcome(f"reserve {r.status_code}")
                    gevent.sleep(_retry_after(r) if r.status_code == 429 else 0)
                else:
                    r.failure(f"unexpected {r.status_code}")
                return
        key = str(uuid.uuid4())
        for _ in range(5):
            with self.client.post("/api/checkout", name="POST checkout", catch_response=True,
                                  json={"reservation_id": reservation_id},
                                  headers={**self.headers, "Idempotency-Key": key}) as c:
                backoff = _shed_or_check(c, 200, 201)
                if c.status_code in (200, 201):
                    _outcome("checkout ok")
            if not backoff:
                break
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
    if os.environ.get("RESULT_FILE"):  # raw numbers, merged across machines by loadtest/merge_results.py
        with open(os.environ["RESULT_FILE"], "w", encoding="utf-8") as f:
            json.dump({"requests": real.num_requests, "failures": real.num_failures,
                       "start": real.start_time, "end": real.last_request_timestamp,
                       "response_times": real.response_times,
                       "errors": {f"{e.method} {e.name}: {e.error}": e.occurrences for e in stats.errors.values()},
                       "outcomes": dict(outcomes)}, f)
