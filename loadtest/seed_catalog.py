"""Seed the brief's sale for a load test: many stores x products with a few units
each, plus buyer tokens, through /api/eval/setup. Writes the file Locust reads
(TOKENS_FILE) with the scenario.

    python loadtest/seed_catalog.py --host https://<app> --stores 500 --products 20 \\
        --stock 5 --users 10000 --out seed.json

500 stores x 20 products x 5 units = 50,000 units, the brief's numbers.
The live demo catalog is the same with --prefix "" --users 0.
"""

import argparse
import asyncio
import json
import time

import httpx


async def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--host", required=True)
    p.add_argument("--stores", type=int, default=500)
    p.add_argument("--products", type=int, default=20)
    p.add_argument("--stock", type=int, default=5)
    p.add_argument("--users", type=int, default=10_000)
    p.add_argument("--prefix", default="wide", help='"" for the demo catalog (store_1, prod_1, ...)')
    p.add_argument("--concurrency", type=int, default=48)
    p.add_argument("--out", required=True)
    args = p.parse_args()

    if args.prefix:  # load-test items, kept apart from the demo catalog
        stores = [f"{args.prefix}_store_{i:03d}" for i in range(1, args.stores + 1)]
        products = [f"{args.prefix}_prod_{j:02d}" for j in range(1, args.products + 1)]
    else:  # the demo catalog: store_1..store_N, prod_1..prod_M
        stores = [f"store_{i}" for i in range(1, args.stores + 1)]
        products = [f"prod_{j}" for j in range(1, args.products + 1)]
    items = [(s, pr) for s in stores for pr in products]
    gate = asyncio.Semaphore(args.concurrency)
    failed: list[tuple[str, str, str]] = []
    started = time.monotonic()

    async with httpx.AsyncClient(base_url=args.host.rstrip("/"), timeout=60) as http:
        async def seed(store: str, product: str, users: int = 0) -> dict | None:
            async with gate:
                for attempt in range(4):
                    try:
                        r = await http.post("/api/eval/setup", json={"store_id": store, "product_id": product,
                                                                     "stock": args.stock, "users": users})
                        if r.status_code == 200:
                            return r.json()
                        error = f"HTTP {r.status_code}"
                    except httpx.HTTPError as err:
                        error = type(err).__name__
                    await asyncio.sleep(1 + attempt)
                failed.append((store, product, error))
                return None

        await asyncio.gather(*(seed(s, pr) for s, pr in items))
        # Tokens in batches (one setup call issues them), re-seeding the first item's stock.
        tokens: list[dict] = []
        while len(tokens) < args.users:
            batch = await seed(stores[0], products[0], min(5_000, args.users - len(tokens)))
            if batch is None:
                raise SystemExit("could not issue buyer tokens")
            tokens.extend(batch["users"])

    if failed:
        raise SystemExit(f"{len(failed)} items failed to seed, e.g. {failed[:3]}")
    with open(args.out, "w", encoding="utf-8") as f:
        json.dump({"scenario": "wide", "stores": stores, "products": products, "stock": args.stock,
                   "store_id": stores[0], "product_id": products[0], "users": tokens}, f)
    print(f"seeded {len(items)} items ({len(stores)} stores x {len(products)} products, "
          f"{len(items) * args.stock} units) and {len(tokens)} buyers in {time.monotonic() - started:.0f} s")


if __name__ == "__main__":
    asyncio.run(main())
