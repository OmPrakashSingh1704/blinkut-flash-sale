"""The live sale board: sell-out forecast, stock rebalancing and the war-room snapshot.

Everything here reads and writes Redis only (see blinkut/common/live.py). The catalog's
event consumer records each batch of inventory events; one catalog process at a time
(a Redis lease) rebuilds the snapshot every few seconds.
"""

import asyncio
import math
import os
import socket
import time
from collections import Counter, defaultdict

import orjson

from ..common import live
from ..common.log import log
from ..common.metrics import metrics
from ..common.redisx import redis
from ..common.singleton import Singleton

PERIOD_S = 3          # snapshot rebuilt this often
WINDOW_S = 60         # sales velocity measured over the last minute
HORIZON_S = 600       # plan stock for the next 10 minutes
SOON_S = 300          # "sells out soon": within 5 minutes
DONOR_RADIUS_KM = 30  # stock is moved only within a city
DONOR_COVER = 1.5     # a donor keeps 1.5x what it expects to sell in the horizon, plus one
MAX_LISTED = 15


def plan(items: dict[tuple[str, str], tuple[int, int]], rates: dict[tuple[str, str], float],
         positions: dict[str, tuple[float, float]]) -> dict:
    """Forecast and rebalancing, as a pure function of the current state.

    items:     (store, product) -> (available, total)
    rates:     (store, product) -> units reserved per second, over the last minute
    positions: store -> (lat, lng)

    An item is at risk if it is selling and will run out within the horizon (or has just
    run out while buyers still want it). It needs enough units to cover the horizon. Other
    stores in the same city with the same product, selling slower, give what they can spare;
    whatever nobody can spare becomes a restock suggestion.
    """
    at_risk, by_product = [], defaultdict(list)
    for key, (available, _total) in items.items():
        rate = rates.get(key, 0.0)
        by_product[key[1]].append(key)
        if rate <= 0:
            continue
        eta = available / rate
        if eta < HORIZON_S:
            need = math.ceil(rate * HORIZON_S) - available
            if need > 0:
                at_risk.append((eta, key, need, rate))
    at_risk.sort()

    spare: dict[tuple[str, str], int] = {}
    for key, (available, _total) in items.items():
        keep = math.ceil(rates.get(key, 0.0) * HORIZON_S * DONOR_COVER) + 1
        if available > keep:
            spare[key] = available - keep

    transfers, restock = [], []
    for eta, key, need, rate in at_risk:
        store, product = key
        here = positions.get(store)
        donors = []
        if here:
            for other in by_product[product]:
                if other != key and spare.get(other, 0) > 0 and other[0] in positions:
                    km = live.distance_km(here, positions[other[0]])
                    if km <= DONOR_RADIUS_KM:
                        donors.append((km, other))
        for km, other in sorted(donors):
            if need <= 0:
                break
            qty = min(need, spare[other])
            spare[other] -= qty
            need -= qty
            transfers.append({"product_id": product, "from": other[0], "to": store, "qty": qty,
                              "km": round(km, 1)})
        if need > 0:
            restock.append({"store_id": store, "product_id": product, "qty": int(math.ceil(need / 5) * 5),
                            "sells_out_in_s": round(eta)})

    hot = [{"store_id": k[0], "product_id": k[1], "available": items[k][0], "per_min": round(r * 60, 1),
            "sells_out_in_s": round(eta)} for eta, k, _need, r in at_risk[:MAX_LISTED]]
    return {"hot": hot, "transfers": transfers[:MAX_LISTED], "restock": restock[:MAX_LISTED],
            "selling_out_soon": sum(1 for eta, *_ in at_risk if eta < SOON_S),
            "transfer_count": len(transfers), "restock_count": len(restock)}


def summarize(sale: str, items: dict[tuple[str, str], tuple[int, int]], rates: dict[tuple[str, str], float],
              invariant: dict | None, now: float) -> dict:
    """The war room's whole view: per-store totals for the map, plus plan()."""
    stores: dict[str, dict] = {}
    for (store, _product), (available, total) in items.items():
        s = stores.get(store)
        if s is None:
            city, lat, lng = live.place(store)
            s = stores[store] = {"id": store, "city": city, "lat": lat, "lng": lng, "a": 0, "t": 0, "r": 0.0, "out": 0}
        s["a"] += available
        s["t"] += total
        s["out"] += available == 0
    for (store, _product), rate in rates.items():
        if store in stores:
            stores[store]["r"] += rate
    for s in stores.values():
        s["r"] = round(s["r"] * 60, 1)  # units per minute
    positions = {s["id"]: (s["lat"], s["lng"]) for s in stores.values()}
    units_total = sum(s["t"] for s in stores.values())
    units_left = sum(s["a"] for s in stores.values())
    return {
        "sale": sale, "at": round(now, 3), "window_s": WINDOW_S, "horizon_s": HORIZON_S,
        "totals": {"stores": len(stores), "items": len(items), "units_total": units_total, "units_left": units_left,
                   "units_per_s": round(sum(r for k, r in rates.items() if k in items), 1),
                   "items_sold_out": sum(1 for a, _t in items.values() if a == 0)},
        "invariant": invariant,
        "stores": sorted(stores.values(), key=lambda s: s["id"]),
        **plan(items, rates, positions),
    }


class LiveBoard(metaclass=Singleton):
    LEASE = "live:snapshot:lease"

    def __init__(self) -> None:
        self.name = f"{socket.gethostname()}-{os.getpid()}"

    async def record(self, changed: list[dict]) -> None:
        """Called with each committed batch of the catalog's events. Best effort: the
        snapshot is a view, so a lost write only makes it a little stale."""
        latest: dict[tuple[str, str], dict] = {}
        reserved: Counter = Counter()
        for event in changed:
            d = event.get("data") or {}
            if "available" not in d:
                continue
            key = (d["store_id"], d["product_id"])
            latest[key] = d
            if event.get("type") == "inventory.reserved":
                reserved[key] += int(d.get("qty") or 1)
        if not latest:
            return
        now = time.time()
        bucket = live.sold(int(now // live.BUCKET_S))
        sales = set()
        pipe = redis.client.pipeline(transaction=False)
        for (store, product), d in latest.items():
            available, total = int(d["available"]), int(d.get("total", d["available"]))
            sale = live.sale_of(store)
            sales.add(sale)
            pipe.hset(live.avail(product), store, available)
            pipe.hset(live.items(sale), f"{store}|{product}", f"{available},{total}")
        for store in {s for s, _p in latest}:  # cheap and idempotent: the map survives a Redis restart
            _city, lat, lng = live.place(store)
            pipe.geoadd(live.GEO, (lng, lat, store))
        for (store, product), qty in reserved.items():
            pipe.hincrby(bucket, f"{store}|{product}", qty)
        if reserved:
            pipe.expire(bucket, 900)
        for sale in sales:
            pipe.expire(live.items(sale), live.KEEP_S)
        for product in {p for _s, p in latest}:
            pipe.expire(live.avail(product), live.KEEP_S)
        pipe.zadd(live.SALES, {sale: now for sale in sales})
        try:
            await pipe.execute()
        except Exception as err:
            log.warning("live board update failed", error=str(err))

    async def snapshot(self, now: float | None = None) -> dict | None:
        """Builds the current sale's view from Redis: the sale with the latest change."""
        now = time.time() if now is None else now
        r = redis.client
        latest = await r.zrevrange(live.SALES, 0, 0)
        if not latest:
            return None
        sale = latest[0]
        current = int(now // live.BUCKET_S)
        buckets = range(current - WINDOW_S // live.BUCKET_S + 1, current + 1)  # the last minute, this window partial
        pipe = r.pipeline(transaction=False)
        pipe.hgetall(live.items(sale))
        pipe.get(live.INVARIANT)
        for b in buckets:
            pipe.hgetall(live.sold(b))
        raw_items, raw_invariant, *sold = await pipe.execute()
        items = {}
        for field, value in raw_items.items():
            store, _, product = field.partition("|")
            available, _, total = value.partition(",")
            items[(store, product)] = (int(available), int(total or available))
        window = (WINDOW_S - live.BUCKET_S) + (now % live.BUCKET_S) or 1
        units: Counter = Counter()
        for bucket in sold:
            for field, qty in bucket.items():
                store, _, product = field.partition("|")
                if (store, product) in items:
                    units[(store, product)] += int(qty)
        rates = {k: v / window for k, v in units.items()}
        invariant = orjson.loads(raw_invariant) if raw_invariant else None
        return summarize(sale, items, rates, invariant, now)

    async def run(self) -> None:
        """Rebuilds the snapshot every few seconds, in one catalog process at a time."""
        while True:
            try:
                if await redis.client.set(self.LEASE, self.name, nx=True, px=PERIOD_S * 1000 - 200):
                    snap = await self.snapshot()
                    if snap is not None:
                        await redis.client.set(live.SNAPSHOT, orjson.dumps(snap), ex=60)
                        metrics.live_selling_out_soon.set(snap["selling_out_soon"])
                        metrics.live_rebalance.set(snap["transfer_count"])
                        metrics.live_units_per_s.set(snap["totals"]["units_per_s"])
                    await self.redis_health()
            except asyncio.CancelledError:
                raise
            except Exception as err:
                log.warning("live board snapshot failed", error=str(err))
            await asyncio.sleep(PERIOD_S)

    async def redis_health(self) -> None:
        """Redis memory and stream lag, as metrics (there is no separate Redis exporter):
        a full Redis once stopped the outbox relay, so it gets an alert."""
        from ..common.events import CHECKOUT_STREAM, INVENTORY_STREAM

        r = redis.client
        info = await r.info("memory")
        metrics.redis_memory.labels("used").set(info.get("used_memory", 0))
        metrics.redis_memory.labels("max").set(info.get("maxmemory", 0))
        for stream in (INVENTORY_STREAM, CHECKOUT_STREAM):
            try:
                groups = await r.xinfo_groups(stream)
            except Exception:
                continue
            for g in groups:
                metrics.stream_lag.labels(stream, g["name"]).set(g.get("lag") or 0)
                metrics.stream_pending.labels(stream, g["name"]).set(g.get("pending") or 0)


live_board = LiveBoard()
