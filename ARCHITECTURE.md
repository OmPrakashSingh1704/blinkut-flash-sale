# Architecture

## Diagram

```mermaid
flowchart LR
  client([Client]) --> gw[Gateway<br/>JWT, rate limit,<br/>waiting room, backpressure]
  gw -->|GET products| cat[Catalog<br/>read model + cache]
  gw -->|reserve| inv[Inventory<br/>source of truth]
  gw -->|checkout, orders, webhook| co[Checkout<br/>saga orchestrator]
  co -->|hold / confirm / release| inv
  co -->|price| cat
  co -->|charge / refund| pay[Payment mock]
  pay -.->|signed webhook, delayed| co
  inv -->|outbox| bus[(Redis Streams)]
  co -->|outbox| bus
  bus -->|inventory.events| cat
  bus -->|checkout.events| notif[Notifier]
  inv & co & cat & notif --- pg[(Postgres<br/>schema per service)]
```

### Deployment (live)

```mermaid
flowchart LR
  user([Buyers]) --> cf[CloudFront<br/>TLS, product pages cached ~1 s]
  cf --> caddy
  subgraph edge["edge: t3.small, public"]
    caddy[Caddy<br/>in-flight cap, least_conn] 
    redis[(Redis<br/>streams, limits, caches)]
    pay[Payment mock]
    obs[Prometheus, Loki,<br/>Grafana, ops copilot]
  end
  subgraph app1["app: m7i-flex.large"]
    s1[gateway, catalog,<br/>inventory, checkout, notifier]
  end
  subgraph app2["app2: m7i-flex.large"]
    s2[gateway, catalog,<br/>inventory, checkout, notifier]
  end
  subgraph dbs["db: c7i-flex.large"]
    pg[(Postgres 16)]
  end
  caddy --> s1 & s2
  s1 & s2 --> pg
  s1 & s2 --> redis
  s1 & s2 -->|charge| pay
  pay -.->|webhook, back to the server<br/>that created the order| s1 & s2
```

Each app server runs the full set of services, and each gateway calls the services on its own server, so a request never crosses between app servers. Shared state lives only in Postgres and Redis. The payment mock runs on the edge server (its CPU was competing with checkout on the app servers). Each order records which server created it, and the webhook goes back there (`CHECKOUT_URL`). Only Caddy is reachable from the internet. Every server runs the same image, built once per server from a multi-stage `Dockerfile` (`uv sync --frozen`), and the deploy script builds and starts every server at the same time.

Observability runs beside it: Prometheus scrapes every service, Vector ships every container's JSON logs to Loki, Grafana shows both (plus CloudFront's own request and error counts from CloudWatch), and the ops copilot (an MCP server) reads Prometheus and Loki to explain incidents. See [docs/observability.md](docs/observability.md).

## Data model

| Schema | Table | Purpose |
|---|---|---|
| inventory | `stock` | `(store_id, product_id)` → `total`, `available` (CHECK ≥ 0), `version` |
| inventory | `reservations` | holds: `HELD → CHECKOUT → CONFIRMED`, or `RELEASED`; `expires_at` is the TTL |
| checkout | `orders` | saga state: `PENDING_PAYMENT → PAID → CONFIRMED`, or `CANCELLING → CANCELLED`; `refund_status` |
| checkout | `idempotency_keys` | `(user_id, key)` → request hash and order id |
| checkout | `payment_events` | webhook event ids, for de-duplication |
| catalog | `products` | read model: name, price, available, `stock_version` |
| notify | `notifications` | sent notifications, one per event |
| every schema | `outbox`, `processed_events` | transactional outbox; consumer de-duplication |

## Consistency model

- **Inventory is strongly consistent.** A reservation is one conditional `UPDATE ... SET available = available - qty WHERE available >= qty`. Postgres row locks serialize buyers of the same item, and a CHECK constraint keeps `available` at zero or above. Oversell is impossible by construction, not by timing.
- **The catalog is eventually consistent.** It is built from inventory events and usually trails by well under a second. A stale "in stock" only means a buyer gets a 409 on reserve.
- **Checkout is a saga.** Each step is a conditional state transition, so steps can be retried and racing steps can't both win. Compensations: release the hold, refund the payment.
- **One SQL statement per step.** Each write step, with its outbox event, is a single statement made of data-modifying CTEs, so it costs one round trip and one commit:
  - reserve: decrement, hold and `inventory.reserved`
  - checkout: order, `order.created` and the idempotency key
  - payment webhook: the move to `PAID`, `order.paid` and the payment record
  - inventory confirm, and the saga's final moves

  Event data that depends on the updated row is built in SQL (`jsonb_build_object`), and tests check it matches what the Python code built. Fewer round trips also mean a hot stock row stays locked only for that one statement and its commit.

## Saga

1. Reserve: the hold has a TTL (default 120 s).
2. Checkout: claim the hold (`CHECKOUT`) and extend it past the payment window; create the order; request the charge with the order id as the provider's idempotency key.
3. Webhook: verify the signature; in one statement, record the event id, move `PENDING_PAYMENT → PAID` and write `order.paid`. Then confirm the hold and move `PAID → CONFIRMED`. If the order wasn't waiting for payment (a repeat, or a late payment after a cancel), the webhook takes the slower path: duplicates are acknowledged, and late payments are flagged for refund.
4. Failure: payment failed or no webhook before `pay_deadline` → `CANCELLING` → release the hold → `CANCELLED`.
5. Late success after cancel → refund. Hold already gone when payment lands → cancel and refund.
6. A sweeper retries any step left unfinished by a crash or an outage.

## Spike protection

- Per-user token bucket and a per-item admission bucket (the waiting room) in Redis, both answering 429 with `Retry-After`.
- Per-instance cap on in-flight upstream calls (backpressure), 429 when full.
- **Caddy's in-flight cap.** Beyond 256 requests in flight to the gateway (`GATEWAY_MAX_INFLIGHT`), Caddy answers 429 itself, with `Retry-After` spread over 2–6 s, instead of queueing without limit. Checkout, webhooks and product-page reads are exempt. Without it, a 10,500-buyer crowd made Caddy hold 728 MB of waiting requests and the server swapped.
- **Spread retries.** Every 429 carries a random `Retry-After` of 2–6 s, so a refused crowd comes back spread out rather than all in the next second.
- **Queue-time shedding.** Caddy stamps each request's arrival (`X-Request-Start`); the gateway answers 429 at once for anything that already waited over 500 ms, before doing any work. Caddy holds a bounded pool of connections to the gateway, so a spike queues cheaply in Caddy instead of overflowing the gateway's accept queue.
- **Shedding by priority.** Checkout and payment webhooks are never shed: only buyers holding stock can check out, so that traffic is bounded by the stock, and turning it away would let holds expire unsold. Catalog reads and new reserves are shed first.
- Sold-out items are flagged in Redis for one second. The gateway checks the flag first and answers 409 itself, so after a sell-out the crowd's attempts never reach inventory or Postgres.
- **One Redis call before a reserve.** One Lua script checks the sold-out flag, the buyer's rate limit and the item's waiting room, in that order. It is loaded once and then called by its hash (`EVALSHA`). Together with an in-memory price cache in checkout (about a minute) and `hiredis` for parsing replies, this halved Redis calls per purchase (about 8 → 4).
- With two gateways, Caddy sends each request to the one with fewer requests in flight (`least_conn`).
- CloudFront in front: TLS ends at the edge, and public product pages are cached there for about a second (keyed on query string and `API-Version`). Everything else passes through uncached. Pages are sent with `stale-while-revalidate=10, stale-if-error=60`, so readers get the previous copy while the edge refreshes it, or while the server is failing, instead of all waiting on one refresh.
- The gateway answers fresh cached catalog pages straight from Redis (one round trip) and calls the catalog only on a miss.
- The catalog serves from its own table and a Redis cache. It never calls inventory, so it stays up when inventory is slow.
- Paginated catalog pages are cached per store version; any stock change bumps the version, retiring every page at once. Because of that, the page TTL (15 s) only matters if a bump is lost; at 2 s, a sale across 500 stores rebuilt ~126 unchanged pages a second.
- **Cache stampede protection.** During a sale the version changes constantly, so misses are frequent. Concurrent misses in one process share a single query (single-flight). Across instances only the holder of a short Redis lock rebuilds a page, and everyone else gets the last good copy (stale-while-revalidate, kept 60 s). Fresh entries get ±20% TTL jitter so they don't expire together. Checkout's price lookups are single-flighted too.
- If Redis is down, limits fail open and caches are skipped; correctness rests on Postgres alone.

## The live sale board (Redis only)

Three features read one live view of the sale: the war room (`/warroom`), the sell-out forecast with stock rebalancing, and "never lose a sale". That view lives in Redis only. Postgres remains the source of truth, and none of these features adds a query to it.

```mermaid
flowchart LR
  inv[Inventory] -->|outbox| bus[(inventory.events)]
  bus --> cat[Catalog consumer]
  cat -->|read model| pg[(Postgres)]
  cat -->|after each batch| mirror[(Redis: live:geo, live:avail:*,<br/>live:items:*, live:sold:*)]
  mirror --> board[Snapshot every 3 s<br/>forecast + transfers]
  board --> snap[(live:snapshot)]
  snap --> gw1[Gateway /api/v1/live] --> war[War room page]
  mirror --> gw2[Gateway: SOLD_OUT<br/>nearest stores]
  inv -->|own check, every 15 s| inv2[(live:invariant)] --> snap
```

- **Recording.** The catalog's consumer already applies every inventory event. After each committed batch it writes to Redis in one pipeline:
  - the item's latest available and total
  - units reserved in the current 10-second window
  - the store's position in a Redis GEO set

  Redeliveries change nothing, because only events that changed the read model are recorded.
- **Store positions.** Stores in this project carry no address, so each is placed from a hash of its id in one of 16 Indian cities, within 12 km of the centre: the same store always lands in the same spot. A real deployment would load addresses instead. Nothing else changes.
- **Forecast and rebalancing** (`blinkut/catalog/live.py`, `plan()`). Every 3 s, one catalog process (it holds a Redis lease) reads the mirror and works out:
  - each item's sales rate over the last minute, and when it will sell out at that rate
  - which items will run out within 10 minutes, and how many units each needs to cover them
  - which stores in the same city can spare some: they keep 1.5× what they expect to sell themselves, plus one
  - transfers, nearest store first; whatever no nearby store can spare becomes a restock suggestion

  `plan()` is a pure function and is unit-tested on hand-made numbers.
- **Never lose a sale.** When an item is sold out at the buyer's store, the 409 also lists the nearest stores that still have it, up to 30 km. One Lua script answers this in a single Redis call: GEO search, then each candidate's availability. A buyer who sends `nearest_if_sold_out: true` gets the hold at the nearest such store instead (201, with `store_id`, `instead_of`, `distance_km`).
  - Each substitute goes through its own sold-out flag and waiting room, and Postgres's conditional `UPDATE` still decides.
  - After a sell-out the same question comes thousands of times a second, so each answer is kept in the gateway process for one second.
  - Off by default, so the contract's reserve behaves exactly as before.
- **The oversell figure on the war room** comes from inventory's own check, which counts stock rows outside 0…total in Postgres every 15 s and publishes the result to Redis and Prometheus. The war room only reads that published result.

## Ids, TTLs and Redis memory

- **Ids are UUIDv7** (`blinkut/common/ids.py`): they sort by creation time, so new rows go to the end of each primary-key index instead of random pages, and an id shows when it was made. The code uses the standard library's `uuid.uuid7` on Python 3.14+, and the `uuid6` backport on 3.13.
- **Every cache TTL is jittered** (`blinkut/common/jitter.py`): ±20% for caches, 0 to +20% for markers that must not expire early. Entries written together during a spike then expire at different times. Reservation TTLs, lock leases and tokens are exact.
- **Redis has to hold the event streams.** In one long test the streams filled Redis's 200 MB, the outbox relay could no longer publish, and the catalog fell behind. Fixes:
  - Streams are capped at 200,000 entries each (`STREAM_MAXLEN`). The outbox tables remain the durable log.
  - Redis has 512 MB with `noeviction`, so a full Redis refuses writes rather than silently dropping limits or events.
  - Postgres, Redis and Prometheus restart on their own after a reboot.

## Trade-offs

- **Postgres row lock vs a Redis counter for stock.** Postgres keeps the stock and the reservation in one transaction, so there is no reconciliation. The cost is a ceiling on throughput for a single hot row, which the waiting room keeps below.
- **Redis Streams vs Kafka.** One less system to run, with consumer groups, acknowledgements and replay. Weaker durability than Kafka; the outbox tables are the durable log, and the read model can be rebuilt from them (`tools.replay_catalog`).
- **Version checks instead of partitioned ordering.** Consumers ignore stale versions, which is simpler than one consumer per partition.
- **One database, schema per service.** Cheaper to run; services still never touch each other's tables.
- **Single-statement CTEs vs plain step-by-step SQL.** One statement per step is fewer round trips and shorter row locks; at the start of this work, Python time per request (driver, framework) was the limit, not Postgres. The cost: event payloads are partly built in SQL, so the event's shape lives in two places. Tests pin them together.
- **Full copies of the services on each app server vs one server per service.** Adding a server adds capacity for everything and keeps calls local. The cost: the busiest service can't be scaled on its own.
- **Payment mock on the edge server.** The mock stands in for an outside provider, so it belongs off the app servers. It now shares the edge with Caddy and Redis, which is the next server to fill up.
- **A Redis mirror for the live view vs querying Postgres.** The war room, the forecast and the sold-out alternatives can each be asked for often, and Postgres is the one thing every purchase needs. So they read a mirror the catalog's consumer keeps anyway. It can trail Postgres by a moment. That's harmless here: an alternative store that has just sold out answers 409 to the actual reserve, and the gateway tries the next one.
- **Placed stores vs real addresses.** Store positions are derived from ids, which is enough to show the mechanism. Real addresses would replace one function (`live.place`).
- **Autoscaling on Kubernetes, not on the EC2 servers.** The Helm chart (`deploy/helm/blinkut`) scales gateway, catalog, inventory, checkout and notifier on CPU, quickly up and slowly down. It ran on a local k3s cluster, where the gateway went from 2 to 10 pods within 45 s of load starting. The live EC2 servers are not autoscaled, for two reasons: the account allows only small instance types, and the link must stay up until judging, so changing that setup now isn't worth the risk. Adding an app server there is one command.
- **A rule-based copilot vs sending telemetry to a language model.** `explain_errors` checks known failure shapes (dependency down, failing, slow, restarted, traffic jump, payment failures) and shows the queries behind each claim, so its answers can be checked and it needs no outside service. An AI client that connects over MCP can still go further with the raw tools (`query_metrics`, `search_logs`, `trace_request`).

## What breaks first at 10x

Measured on the live deployment ([`docs/load-test.md`](docs/load-test.md)). Zero oversell held in every run, including the ones that collapsed.

- **Checkout** (4,200 buyers each reserving and paying, across 2,000 items, 4 servers): **about 315 checkouts/s**, 0 errors in 274,832 requests. CPU at that rate:

  | Server | Idle | Biggest users |
  |---|---|---|
  | Both app servers | 0% | checkout ~70%, gateway ~55%, inventory ~46% |
  | Edge | 14% | payment mock ~69%, Caddy ~61% |
  | Postgres | 26% | |

  The limit is Python CPU spent on HTTP calls between services, not the database. On a single `t3.small` the same checkout flow managed about 24/s, with 1.5–4% of checkouts failing.
- **One hot item** (one server, before the split): about 18,000 requests/s. CloudFront answers ~95% of requests (product pages), so the limit was Caddy terminating TLS for the CDN's 10,000+ connections on two cores.
- **The brief's 500-store browse-and-buy mix** (one server): about 1,250 requests/s at 3,600 buyers. At 10,500 buyers that server ran out of memory. Not re-run on four servers.

In order, what to do next:

1. **Fewer hops per purchase.** Checkout calls inventory and the price lookup over HTTP; merging reserve and checkout into one process, or moving between services something lighter than JSON over HTTP, would remove most of the remaining per-order CPU. Adding app servers also works: they are interchangeable.
2. **Give the edge more room.** The edge server is next to fill up. Steps: move the payment mock to its own server, move TLS to a load balancer, and Redis to a managed instance.
3. **Push stock changes to the edge instead of re-reading pages.** Serve availability as a small, separately cached document, or patch cached pages from the outbox events.
4. **A real admission queue for reserves** (places in line, admitted at the rate inventory takes them) instead of shedding retries.
5. **Then the hot stock row** for a single item at about 10x: split its stock across several rows and draw from them in turn.
