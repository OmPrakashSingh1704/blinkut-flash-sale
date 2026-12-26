"""Chaos test (G1) and incident demo: take inventory down during a sale, check
that the system recovers with nothing lost or oversold, then ask the ops copilot
why checkout errors spiked.

    python scripts/chaos_check.py --base-url https://<host> \\
        --stop-cmd  "docker compose stop inventory" \\
        --start-cmd "docker compose start inventory" \\
        --copilot-url https://<host>/mcp --copilot-token $OPS_TOKEN

Buyers reserve one unit, browse for a few seconds, then check out; on a 503 they
retry later with the same Idempotency-Key, like a real app. Inventory is stopped
`--outage-at` seconds in, for `--outage` seconds.

Passes when: confirmed orders never exceed stock; every order reaches a final
state (CONFIRMED or CANCELLED) after the outage; errors happened during the
outage and stopped after it; and the copilot names inventory as the cause.
"""

import argparse
import asyncio
import random
import shlex
import subprocess
import sys
import time
import uuid
from collections import Counter, defaultdict
from datetime import datetime, timezone

import httpx

sys.path.insert(0, __file__.rsplit("scripts", 1)[0] + "scripts")
from ask_copilot import Copilot  # noqa: E402


class ChaosCheck:
    def __init__(self, args) -> None:
        self.args = args
        self.http = httpx.AsyncClient(base_url=args.base_url.rstrip("/"), timeout=10)
        self.store, self.product = "chaos_store", f"chaos_{uuid.uuid4().hex[:6]}"
        self.started = 0.0
        self.outage_start: datetime | None = None
        self.outage_end: datetime | None = None
        self.calls: dict[str, Counter] = defaultdict(Counter)  # phase -> "route status" -> n
        self.orders: dict[str, dict] = {}

    def phase(self) -> str:
        if self.outage_start is None:
            return "before"
        return "during" if self.outage_end is None else "after"

    def record(self, route: str, status: int) -> None:
        self.calls[self.phase()][f"{route} {status}"] += 1

    async def setup(self) -> list[dict]:
        r = await self.http.post("/api/eval/setup", json={"store_id": self.store, "product_id": self.product,
                                                           "stock": self.args.stock, "users": self.args.buyers})
        r.raise_for_status()
        return r.json()["users"]

    async def buyer(self, user: dict, deadline: float) -> None:
        auth = {"Authorization": f"Bearer {user['token']}"}
        while time.monotonic() < deadline:
            r = await self._post("/api/cart/reserve", "reserve", auth,
                                 {"store_id": self.store, "product_id": self.product, "qty": 1})
            if r is None or r.status_code != 201:
                await asyncio.sleep(1 if r is None or r.status_code >= 500 else 0.5)
                continue
            reservation = r.json()["reservation_id"]
            await asyncio.sleep(random.uniform(0.5, self.args.think_max))  # browsing
            key = str(uuid.uuid4())
            for _ in range(12):  # retry with the same key, as a real client would
                c = await self._post("/api/checkout", "checkout", {**auth, "Idempotency-Key": key},
                                     {"reservation_id": reservation})
                if c is not None and c.status_code in (200, 201):
                    order = c.json()
                    self.orders[order["id"]] = {"auth": auth, "status": order["status"]}
                    break
                if c is not None and c.status_code < 500 and c.status_code != 429:
                    break  # 4xx: hold gone, not retryable
                await asyncio.sleep(3)
            await asyncio.sleep(random.uniform(0.2, 1.0))

    async def _post(self, path: str, route: str, headers: dict, body: dict):
        try:
            r = await self.http.post(path, headers=headers, json=body)
        except httpx.HTTPError:
            self.record(route, 599)
            return None
        self.record(route, r.status_code)
        return r

    def run_cmd(self, cmd: str) -> None:
        print(f"$ {cmd}", flush=True)
        subprocess.run(cmd if sys.platform == "win32" else shlex.split(cmd), check=True, shell=sys.platform == "win32")

    async def outage(self) -> None:
        await asyncio.sleep(self.args.outage_at)
        self.outage_start = datetime.now(timezone.utc)
        await asyncio.to_thread(self.run_cmd, self.args.stop_cmd)
        await asyncio.sleep(self.args.outage)
        await asyncio.to_thread(self.run_cmd, self.args.start_cmd)
        self.outage_end = datetime.now(timezone.utc)

    async def settle(self) -> Counter:
        """Wait until every order is final: the saga must finish what the outage interrupted."""
        deadline = time.monotonic() + self.args.settle
        while True:
            pending = 0
            for order_id, info in self.orders.items():
                if info["status"] in ("CONFIRMED", "CANCELLED"):
                    continue
                r = await self.http.get(f"/api/orders/{order_id}", headers=info["auth"])
                if r.status_code == 200:
                    info["status"] = r.json()["status"]
                pending += info["status"] not in ("CONFIRMED", "CANCELLED")
            if pending == 0 or time.monotonic() > deadline:
                return Counter(info["status"] for info in self.orders.values())
            await asyncio.sleep(3)

    async def ask_copilot(self) -> tuple[bool, str]:
        if not self.args.copilot_url:
            return True, "skipped (no --copilot-url)"
        await asyncio.sleep(self.args.scrape_wait)  # let Prometheus and Loki catch up
        at = (self.outage_start.timestamp() + min(20, self.args.outage / 2))
        at_iso = datetime.fromtimestamp(at, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        report = await Copilot(self.args.copilot_url, self.args.copilot_token).call(
            "explain_errors", {"service": "checkout", "at": at_iso, "window_minutes": 6})
        top = (report.get("causes") or [{}])[0].get("title", "")
        return "inventory" in top.lower(), report["summary"]

    async def run(self) -> bool:
        users = await self.setup()
        print(f"seeded {self.store}/{self.product}: {self.args.stock} units, {len(users)} buyers", flush=True)
        self.started = time.monotonic()
        deadline = self.started + self.args.duration
        await asyncio.gather(self.outage(), *(self.buyer(u, deadline) for u in users))
        final = await self.settle()

        print("\nresponses by phase:")
        for phase in ("before", "during", "after"):
            print(f"  {phase:>6}: " + ", ".join(f"{k}={v}" for k, v in sorted(self.calls[phase].items())))
        print(f"orders: {dict(final)}")

        errors = {p: sum(v for k, v in self.calls[p].items() if k.split()[-1].startswith("5")) for p in self.calls}
        problems = []
        if final.get("CONFIRMED", 0) > self.args.stock:
            problems.append(f"oversold: {final['CONFIRMED']} confirmed for {self.args.stock} units")
        stuck = sum(n for s, n in final.items() if s not in ("CONFIRMED", "CANCELLED"))
        if stuck:
            problems.append(f"{stuck} orders never reached a final state")
        if errors.get("during", 0) == 0:
            problems.append("no errors during the outage: was inventory really stopped?")
        tail = sum(v for k, v in self.calls["after"].items() if k.split()[-1].startswith("5"))
        if tail > max(5, errors.get("during", 0) // 3):
            problems.append(f"errors continued after recovery ({tail})")
        if not any(info["status"] == "CONFIRMED" for info in self.orders.values()):
            problems.append("no order confirmed at all")

        ok_copilot, summary = await self.ask_copilot()
        when = self.outage_start.astimezone().strftime("%H:%M:%S")
        print(f"\nAsked the copilot: why did checkout errors spike at about {when}?\n  {summary}")
        if not ok_copilot:
            problems.append("the copilot did not name inventory as the most likely cause")

        print("\nRESULT: " + ("PASS" if not problems else "FAIL: " + "; ".join(problems)))
        await self.http.aclose()
        return not problems


def main() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--base-url", required=True)
    p.add_argument("--stop-cmd", required=True)
    p.add_argument("--start-cmd", required=True)
    p.add_argument("--copilot-url")
    p.add_argument("--copilot-token", default="")
    p.add_argument("--stock", type=int, default=200)
    p.add_argument("--buyers", type=int, default=30)
    p.add_argument("--duration", type=float, default=120, help="seconds of traffic")
    p.add_argument("--outage-at", type=float, default=30)
    p.add_argument("--outage", type=float, default=45)
    p.add_argument("--think-max", type=float, default=8, help="longest browse before checkout (keep under the hold TTL)")
    p.add_argument("--settle", type=float, default=240, help="seconds to wait for orders to finish")
    p.add_argument("--scrape-wait", type=float, default=15)
    args = p.parse_args()
    sys.exit(0 if asyncio.run(ChaosCheck(args).run()) else 1)


if __name__ == "__main__":
    main()
