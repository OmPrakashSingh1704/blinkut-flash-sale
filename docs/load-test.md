# Load test results (M6)

Run on 26–27 Dec 2026 against the live deployment: directly (`https://13-55-167-159.sslip.io`) and through the CloudFront CDN in front of it (`https://d2g91dbyo2ja5t.cloudfront.net`).

The first part is the checkout test on today's four servers. The rest are the earlier runs on a single `t3.small`, which found most of the spike protections.

## Checkout: 4,200 buyers who all pay

Last year's sale broke at checkout, so this test has every buyer go through it. Each buyer (`CheckoutBuyer` in `loadtest/locustfile.py`):

1. Opens a random store's product page.
2. Reserves a product.
3. Checks out with an `Idempotency-Key`.

The payment mock then sends its webhook, and the saga confirms or cancels the order. 100 stores × 20 products × 300 units (600,000 units, so the sale never sells out). 4,200 buyers, 4 minutes, from `c7i-flex.large` load machines in the same region (4 machines with 8 Locust processes for the two-app-server runs; 7 and 5 machines for the first two rows), against the server directly. Every row is the same test: same buyers, items and stock. Payment mock at production settings: 10% of payments fail, 2% of webhooks never arrive, 10% are delivered twice.

| Layout and code | Checkouts/s | Requests/s | p95 | p99 | Errors | Oversell |
|---|---|---|---|---|---|---|
| 1 × `t3.small`, each step its own commit | 24 | 624 | 4.7 s | 9.2 s | 1.55% (checkout 503s) | 0 |
| 3 × `t3.small` (Postgres / services / edge) | 65 | 750 | 3.2 s | 5.2 s | 0.108% | 0 |
| app × 2 `c7i-flex.large`, db `t3.small` | 209–223 | 920–949 | 2.5 s | 3.4 s | 0.001–0.003% | 0 |
| db `c7i-flex.large`, app × 2 `m7i-flex.large` | 212 | 925 | 2.6 s | 3.5 s | 0.003% | 0 |
| + payment mock on the edge, order created in one statement, quieter logs | 272 | 1,042 | 2.1 s | 2.8 s | **0.000%** (0 of 255,057) | 0 |
| + one statement per step, one Redis call per gate, `hiredis`, orjson | **315** | **1,122** | **1.8 s** | **2.5 s** | **0.000%** (0 of 274,832) | **0** |

Requests/s counts every request the buyers sent, including 429s (about 120,000 reserves per run are refused by Caddy's in-flight cap, retried 2–6 s later). p95 is mostly those waits; the median is 61 ms.

Database check after the last run, over the 2,000 test items:
- No stock row out of range.
- 67,782 units sold, 32 holds still open when the test stopped (they expire after 2 minutes).
- Every unit accounted for: sold + held + available = total.

Orders: 67,782 `CONFIRMED`, and 9,334 `CANCELLED` (the mock's failed and lost payments). The catalog and the notifier ended with 0 events pending.

CPU sampled 2 minutes into the last run:

| Server | Idle | Biggest users |
|---|---|---|
| app, app2 (`m7i-flex.large`) | 0% | checkout 70%, gateway 55%, inventory 46%, catalog 15%, notifier 12% |
| edge (`t3.small`) | 14% | payment mock 69%, Caddy 61%, Redis 30% |
| db (`c7i-flex.large`) | 26% | Postgres 99% of one core |

| # | Found | Fix |
|---|---|---|
| 12 | One server: checkout slow and failing (503) under load. A profile showed most CPU went to the framework and the database driver, and each checkout made several round trips with a commit each. | One commit per step; the charge is requested in the background after the order is saved; consumers apply events in batches. |
| 13 | The single 2-vCPU server was full. | Split by role: Postgres alone, the services, and an edge server (Caddy, Redis, metrics). Then a second app server: Caddy picks the gateway with fewer requests in flight (`least_conn`). 24 → 65 → ~215 checkouts/s. |
| 14 | Two catalog processes deadlocked applying batches of the same events in different orders. | Each batch is sorted by event key before it is applied. |
| 15 | After about 20 minutes of tests, Redis (200 MB) filled with stream entries; the outbox relay could no longer publish and live checks failed. | Streams capped at 200,000 entries; Redis given 512 MB. See ARCHITECTURE.md. |
| 16 | Postgres stayed down after a server resize: no restart policy. | `restart: unless-stopped` on Postgres, Redis and Prometheus. |
| 17 | The payment mock took CPU on the app servers that checkout needed; each order made several round trips and wrote a log line per step. | Payment mock moved to the edge (webhooks routed back to the server that created the order); the order, its event and the idempotency key written in one statement; routine success lines dropped in production. ~215 → 272 checkouts/s, errors to 0. |
| 18 | About 8 Redis calls and up to 5 Postgres round trips per purchase. | One statement per step (reserve 5 → 1, webhook 5 → 1, confirms 4 → 1); the gateway's three checks in one Lua script; prices cached in process; `hiredis`; the outbox sends stored JSON as is; catalog pages retired once per store per batch; responses built once with orjson. 272 → 315 checkouts/s. |
| 19 | Uvicorn closed idle connections after 5 s, shorter than the clients' keep-alive, so some requests failed on a connection the server had just closed. | Server keep-alive 75 s. |

### With the live sale board on, and a sell-out (27 Dec, later)

| Run | Checkouts/s | Requests/s | p95 | Errors | Result |
|---|---|---|---|---|---|
| Same checkout test after adding the live board, alerts and the sold-out fallback | 304 | 1,105 | 1.9 s | **0.000%** (0 of 270,553) | 74,466 checkouts; 0 oversold, every unit accounted for |
| Sell-out: 100 stores × 20 products × **20** units (40,000), buyers ask for the nearest store (`NEAREST=1`), 3 min | 245 | 1,057 | 1.9 s | 0.001% (1 checkout 503) | **39,797 of 40,000 units sold**; 5,447 of 45,358 checkouts (12%) were sales saved at a nearby store; 0 oversold |

The 304 vs 315 checkouts/s is within the run-to-run spread of this test (the same layout earlier measured 209–223). In the sell-out run, sampled from `/api/v1/live`:
- At 60 s: 18,012 units/min selling, and 1,905 items forecast to sell out within 5 minutes. Transfers were suggested, e.g. 1 × `prod_15` from `store_034` to `store_024`, 11.1 km.
- At 160 s: 256 units left, 1,898 items sold out.
- `ItemsSellingOutSoon` fired, and inventory's Postgres check reported 0 stock rows out of range throughout.

Sold-out reserves by outcome (Prometheus):

| Outcome | Reserves |
|---|---|
| Saved at a nearby store | 5,459 |
| Sold out at every nearby store too | 14,684 |
| Tried nearby stores, but they had just sold out (`missed`) | 502 |

## Setup for the single-server runs

| | |
|---|---|
| System under test | One AWS `t3.small` (2 vCPU, 2 GB RAM + 2 GB swap) in `ap-southeast-2`, the whole stack from `docker-compose.prod.yml`: Caddy (TLS) → gateway → catalog / inventory / checkout / payment mock / notifier, Postgres 16, Redis 7 |
| Load generator | A separate `c7i-flex.large` in the same region, so the numbers measure the system rather than the distance to it. Terminated after the runs. |
| Tool | Locust, `loadtest/locustfile.py`. Each buyer gets a JWT from `/api/eval/setup`, tries to reserve one unit of the sale item until it gets one or it sells out, checks out what it got, then keeps browsing the store's product list. |
| Client behaviour | Honours `Retry-After` on 429, and retries checkout with the same `Idempotency-Key`. |
| Payment mock | Production settings: 10% of payments fail, 2% of webhooks never arrive, 10% are delivered twice, 0.5–3 s delay. |
| Oversell check | `loadtest/verify_oversell.sql` against the database after in-flight payments settled. |

Latency and throughput count real HTTP requests only. A 409 (sold out) or 429 (shed) is a correct answer and is not counted as an error.

## Results

### Current: 3,600 buyers through CloudFront, from 3 load machines

| Run | Buyers | Requests/s | p50 | p95 | p99 | Error rate | Shed (429) | Units sold | Oversell |
|---|---|---|---|---|---|---|---|---|---|
| **Flash sale at scale** | 3,600 (600/s ramp), 500 units, 3 min | **11,540** | 110 ms | **230 ms** | **470 ms** | **0.000%** (0 of 2,023,129) | 6,468 reserves, 1,100 other | 485 / 500 | **0** |

Same single `t3.small` server. Load from 3 `c7i-flex.large` machines in the same region, 6 Locust processes with 600 buyers each, all on one item (`loadtest/aws_loadgen.sh`); percentiles are exact over all processes (`loadtest/merge_results.py` merges their latency histograms). Every buyer reserves, checks out what it got, and from then on keeps browsing the store's products. 3,055 buyers were told "sold out" (409); 60 units came back from failed or abandoned payments and 45 of them sold again. Database check afterwards: 485 sold + 15 available = 500, 0 held, 0 orders in flight, **0 oversold**.

The p50 of 110 ms is mostly distance: the distribution uses `PriceClass_200` (edges in India, not Australia), so load machines in Sydney are served from Jakarta, about 105 ms away. Buyers in India are served from Mumbai.

How the server keeps up: CloudFront serves the product pages, so nearly all of the 11,540 requests/s never reach it. It sees the reserve rush, checkouts, webhooks and order reads. Sampled 100 s in: 5% user CPU, 24% system, 33% waiting on disk (swap), 38% idle.

### Earlier: one load machine through CloudFront

CloudFront terminates TLS at the edge and caches the public product pages for about a second (keyed on the query string and `API-Version`). Everything else (reserve, checkout, webhooks, orders) passes straight through uncached, with all headers and the raw body.

| Run | Buyers | Requests/s | p50 | p95 | p99 | Error rate | Shed (429) | Units sold | Oversell |
|---|---|---|---|---|---|---|---|---|---|
| **Flash spike** | 2,000 (200/s ramp), 500 units, 2 min | **2,139** | 240 ms | **1.2 s** | **3.1 s** | **0.01%** (14 of 257,483) | 16,897 | 478 / 500 | **0** |
| **Sustained** | 300 (50/s ramp), 2 min | **1,130** | 110 ms | **220 ms** | 400 ms | **0.00%** (0 of 135,405) | 1 | 261 | **0** |

During the sustained run the server itself sat at about 9% CPU: after their one reserve, buyers only browse, and the edge serves those pages. The 14 errors in the spike were 503s (9 checkout, 5 reserve): calls that timed out inside the server during the opening rush, when every buyer reserves at once and reserves cannot be cached.

### Direct to the server (no CDN)

| Run | Buyers | Requests/s | p50 | p95 | p99 | Error rate | Shed (429) | Units sold | Oversell |
|---|---|---|---|---|---|---|---|---|---|
| **Flash spike** | 2,000 (200/s ramp), 500 units, 2 min | 907 | 730 ms | **1.3 s** | 14 s | **0.00%** (5 of 109,024) | 85,718 | **493 / 500** | **0** |
| **Sustained** | 300 (50/s ramp), 2 min | **683** | 270 ms | **410 ms** | 860 ms | **0.00%** (0 of 81,874) | 361 | 272 (see below) | **0** |

Database check after the flash spike:

```
stock 500 | available 7 | held 0 | sold 493 | released 70
in flight 0 | oversell 0 | units balance: true
```

The 70 released units are the simulated payment failures and lost webhooks (about 12%); each went back on sale and most were sold again. The last 7 came back after every buyer had already been told "sold out" and stopped trying; in a real sale they would be bought on the next visit. In the sustained run each of the 300 buyers bought one unit; 28 payments failed or timed out, so 272 sold.

**Reading the numbers.** The spike offers about 30 times what a 2-vCPU box can serve. Most of its 907 requests/s are quick 429s with `Retry-After`; the box itself serves about 680 requests/s, as the sustained run shows. p99 in the spike comes from the first seconds of the rush, when requests still wait in Caddy's queue before the gateway can shed them. The 5 unexpected responses were 503s: reserve calls that timed out inside the server at the peak.

## What the load test found, and the fixes

Each row is the same 2,000-buyer spike, on the same server, after the fixes above it. Rows 0–4 ran direct; row 5 through CloudFront; row 6 is the 3,600-buyer run.

| # | Found | Fix | p95 after |
|---|---|---|---|
| 0 | First run: 123 requests/s at p95 4 s with only 200 buyers. A profile (`py-spy`) showed the gateway's HTTP client (`httpx`) as its main CPU cost: its pool scans every open connection per request, and it retries a failing optional import each call. | Service-to-service calls use one `aiohttp` session. 200 buyers: 323 requests/s at p95 1.1 s. | — |
| 1 | p95 48 s and no request ever shed. The gateway ran out of CPU before its in-flight cap was reached, so requests just waited. | Caddy stamps each request's arrival time (`X-Request-Start`, overwriting any client value). The gateway answers 429 at once for anything that waited more than 500 ms (`SHED_QUEUE_MS`). | 46 s |
| 2 | Still 46 s. The kernel had dropped 22,324 connections at the gateway's full accept queue; SYN retries (1, 3, 7, 15, 31 s) made the tail. | Caddy keeps a bounded pool of 128 keep-alive connections to the gateway, so extra requests wait in Caddy, already stamped, and get shed. | 1.2 s |
| 3 | Only 191 of 500 units sold. Checkout was shed like any other request, so buyers holding stock were turned away and their holds expired. | Checkout and payment webhooks are never shed: only holders can check out, so that traffic is bounded by stock. Catalog reads and new reserves are shed first. | 2.0 s, 500 / 500 sold |
| 4 | Catalog reads were most of the traffic and crossed two Python services (gateway, then catalog) for a page already in Redis; Starlette's `BaseHTTPMiddleware` was a large share of every service's CPU. | The gateway answers fresh cached pages from Redis itself, in one round trip (Lua), and calls the catalog only on a miss. Middleware rewritten as plain ASGI. Sustained: 368 → 683 requests/s, p95 790 → 410 ms. | 1.3 s |
| 5 | The server's 2 cores were shared by one gateway process (a full core) and Caddy's TLS. | Gateway runs as 2 processes (metrics summed with Prometheus multiprocess mode): only +4% (683 → 708 requests/s), as the cores were nearly full. CloudFront in front: TLS at the edge and product pages cached there. Sustained 708 → 1,130 requests/s, p95 420 → 220 ms. | 1.2 s, p99 14 s → 3.1 s |
| 6 | 3,600 buyers: a retry storm. 1,028 requests/s, p50 1.9 s, and the item never sold out. 205,493 requests were shed on queue time, and every one was told `Retry-After: 1`, so the whole crowd came back each second, together. The server was at 100% CPU, mostly not in our code: Caddy 65% (logging every request as JSON) and Vector 21% (shipping those lines), against 32% for the gateway. | Refused clients get a random `Retry-After` of 2–6 s (the waiting room: the bucket's wait plus 0–2 s), so retries arrive spread out. Caddy's access log removed (the gateway logs failures with correlation ids; metrics count every request). Shed requests are labelled `(shed)` in metrics. 1,028 → **11,540 requests/s**; shed reserves 164,542 → 6,468; sold out normally. | 230 ms, p99 470 ms |

Zero oversell held in every run, including the broken ones. It rests on the conditional `UPDATE` and the `CHECK (available >= 0)` constraint, not on any of the load protections.

## Finding the ceiling (7 load machines, 14 Locust processes)

Same `t3.small`, through CloudFront, 500 units, after each fix in the table below it.

| Buyers | Requests/s | p95 | p99 | Errors | Sold | Oversell | What limited it |
|---|---|---|---|---|---|---|---|
| 3,600 | **11,540** | 230 ms | 470 ms | **0.000%** | 485 / 500 | 0 | nothing: the clean result |
| 10,500 | 664 | 38 s | 51 s | 92.9% | — | 0 | Caddy held every waiting request: 728 MB, 1.9 GB swap, the server stalled |
| 10,500 | 2,701 | 6.4 s | 16 s | 8.7% | — | 0 | after the in-flight cap: Caddy CPU, ~60% of it garbage collection |
| 10,500 | 4,709 | 4.1 s | 16 s | 19.5% | — | 0 | after GC and TLS tuning: product pages 504 (readers waiting on refreshes) |
| 10,500 | **17,985** | 220 ms | 3.1 s | 1.6% | 296 / 500 | 0 | after stale serving: Caddy at 2 cores with ~10,000 CDN connections |
| 10,500 | **18,284** | 250 ms | 3.4 s | **0.004%** | **490 / 500** | 0 | after the gateway answers "sold out" itself (fix 10): Caddy at ~2 cores, the gateway ~1% |
| 21,000 | 6,482 | 8.9 s | 30 s | 56.8% | 412 / 500 | 0 | past the ceiling: Caddy saturated, CDN timeouts |

**Ceiling: about 18,000 requests/s for this mix on one 2-vCPU server, now with 0.004% errors (115 of 3,209,876 requests) and 490 of 500 units sold.** Beyond that the limit is Caddy terminating TLS for the CDN's connections (10,000+ of them, one set of buffers each) on two cores, not the application: at the peak the gateway used 5% CPU and Postgres 2–13%. Zero oversell held in every run, including the collapsed ones.

Before fix 10, at 10,500 buyers correctness held but sales did not: 182 of 478 holds were not converted (about 57 simulated payment failures, the rest checkouts refused with 503 under load), and their units came back after every other buyer had been told "sold out". After it, the same run sold 490 of 500; the last 10 were held by buyers whose simulated payments were still settling, and the database check found every unit accounted for.

| # | Found (10,500 buyers) | Fix |
|---|---|---|
| 7 | Caddy queued every request waiting for the gateway, without limit: 728 MB, the server swapped 1.9 GB, CloudFront answered 504 even for cached pages. | Caddy refuses at once (429, `Retry-After` spread 2–6 s) beyond 256 requests in flight to the gateway (`GATEWAY_MAX_INFLIGHT`). Checkout, webhooks and product-page GETs are not capped. Container memory limit. |
| 8 | A CPU profile of Caddy (`/debug/pprof`): ~60% garbage collection (a 200 MiB soft limit just above its live heap), ~18% TLS handshakes with the post-quantum X25519MLKEM768 exchange, ~7% logging each capped request with all its headers. | `GOGC=400` with a 300 MiB limit; classic `x25519` / P-256 key exchange; handler errors not logged. |
| 9 | 107k product-page reads failed with 504: CloudFront collapses all readers of a page onto one refresh, and a busy origin made them all wait. | Product pages send `public, max-age=1, stale-while-revalidate=10, stale-if-error=60`: the CDN serves the previous page while refreshing or while the origin fails. 4,709 → 17,985 requests/s. |
| 10 | Checkouts and reserves failed with 503 (inventory timing out on a starved CPU), mostly after the sell-out: every sold-out attempt still went gateway → inventory → Postgres. | The sold-out flag (Redis, 1 s) moved into shared code; the gateway checks it first and answers 409 itself. 9,941 sold-out answers that run, none reaching inventory. Errors 1.6% → 0.004%; sold 296 → 490 of 500. |

## The brief's sale: 500 stores × 20 products

The runs above are the hardest case for stock (one item) but the easiest for the server: everyone reads the same page, which CloudFront answers. The brief's sale is 500 stores × 20 products × 5 units (50,000 units). Buyers there spread across hundreds of pages that each change every few seconds, so far more of the traffic reaches the server.

Each buyer (`WideBuyer` in `loadtest/locustfile.py`) opens a random store's product page, reserves a product the page shows in stock, checks out, and polls the order until it is confirmed or cancelled. A 409 here is correct too: the page was a moment old. Catalog seeded with `loadtest/seed_catalog.py`; same server, 7 load machines, 3 minutes.

| Buyers | Requests/s | p50 | p95 | p99 | Errors | Reserves won | Notes |
|---|---|---|---|---|---|---|---|
| 10,500 | 309 | 28 s | 60 s | 70 s | 38% | 387 | collapsed: out of memory |
| 3,600 | 1,182 | 230 ms | 1.3 s | 4.1 s | 0.61% | 1,083 | 1,345 product pages 503 |
| 3,600 | **1,259** | 240 ms | 1.3 s | 3.3 s | **0.012%** | **2,051** | after fix 11 |

Database check after all three runs, over all 10,000 items: 3,061 units sold, 0 items oversold, no stock row out of range, and every unit accounted for (sold + held + available = 50,000).

**About 4 in 5 requests reached the server** (in the hot-item test, about 1 in 100). At 3,600 buyers the two cores were full: gateway ~80%, Caddy ~50%, catalog ~20-40%. Most reserves were refused by Caddy's in-flight cap (429, retried 2–6 s later), so buyers spent their time waiting rather than failing.

| # | Found | Fix |
|---|---|---|
| 11 | 96% of catalog page reads missed the cache, and 49,588 requests were shed on queue time. Pages expired after 2 s even though every stock change already retires a store's pages (by bumping its version), so 500 busy stores meant ~126 needless rebuilds a second. | Page TTL 2 s → 15 s (`CATALOG_CACHE_TTL_MS`); the version bump still retires a page the moment stock changes. Errors 0.61% → 0.012%, reserves won 1,083 → 2,051. |

**10,500 buyers is past this server's limit for this mix** and is not fixed. The server ran out of memory: Caddy at its 400 MiB limit, 1 GB of swap in use, 70% of CPU time waiting on disk, and CloudFront timing out on product pages (504). The server recovered by itself afterwards. Making it work needs the first two items below.

## What breaks first

- **Checkout, four servers:** the app servers' CPU, at about 315 checkouts/s. Most of it is Python spent on the HTTP calls between gateway, checkout and inventory. The edge server is next (14% idle), and Postgres has room (26% idle).
- **One hot item (single server):** Caddy terminating TLS for CloudFront's 10,000+ connections, at about 18,000 requests/s.
- **The brief's browse-and-buy mix (single server):** the gateway rebuilding pages that change every few seconds, then memory, between 3,600 and 10,500 buyers. Not re-run on four servers.

In order:

1. **Fewer hops per purchase, or more app servers.** App servers are interchangeable, so a third adds capacity directly. Cutting the HTTP calls between services would cut most of the remaining CPU per order.
2. **Room on the edge:** the payment mock on its own server, TLS on a load balancer, a managed Redis.
3. **Keep page reads off the gateway:** serve availability as a small, separately cached document, or patch cached pages from the outbox events.
4. **A real admission queue for reserves** (places in line, admitted at the rate inventory takes them) instead of shedding retries.
5. **Then the hot stock row** for a single item at about 10x. Split its stock across several rows and draw from them in turn.

## Reproduce

The checkout test (seeds 100 stores × 20 products × 300 units first):

```bash
bash loadtest/aws_loadgen.sh up 4
SCENARIO=wide USER_CLASS=CheckoutBuyer HOST=https://<deployment> USERS=4200 STOCK=300 STORES=100 PRODUCTS=20 \
  DURATION=4m SPAWN_RATE=20 bash loadtest/aws_loadgen.sh run
bash loadtest/aws_loadgen.sh down
```

From several AWS machines (how the 11,540 requests/s run was made):

```bash
bash loadtest/aws_loadgen.sh up 3
HOST=https://<deployment> USERS=3600 STOCK=500 DURATION=3m bash loadtest/aws_loadgen.sh run
bash loadtest/aws_loadgen.sh down
```

The brief's sale (seeds 500 stores × 20 products × 5 units first; `SEED_FILE=<results dir>/seed.json` reuses an earlier catalog):

```bash
SCENARIO=wide USER_CLASS=WideBuyer HOST=https://<deployment> USERS=3600 STOCK=5 STORES=500 PRODUCTS=20 \
  DURATION=3m bash loadtest/aws_loadgen.sh run
```

From one machine:

```bash
STOCK=500 EVAL_USERS=2000 STORE_ID=spike locust -f loadtest/locustfile.py --headless \
  -u 2000 -r 200 -t 2m --host https://<deployment>
psql -v store=spike -v product=<product id printed by locust> -f loadtest/verify_oversell.sql
```
