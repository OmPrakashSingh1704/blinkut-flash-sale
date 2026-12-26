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

Observability runs beside it: Prometheus scrapes every service, Vector ships every container's JSON logs to Loki, Grafana shows both, and the ops copilot (an MCP server) reads both to explain incidents. See [docs/observability.md](docs/observability.md).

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

## Saga

1. Reserve: the hold has a TTL (default 120 s).
2. Checkout: claim the hold (`CHECKOUT`) and extend it past the payment window; create the order; request the charge with the order id as the provider's idempotency key.
3. Webhook: verify the signature; record the event id once; `PENDING_PAYMENT → PAID`; confirm the hold; `PAID → CONFIRMED`.
4. Failure: payment failed or no webhook before `pay_deadline` → `CANCELLING` → release the hold → `CANCELLED`.
5. Late success after cancel → refund. Hold already gone when payment lands → cancel and refund.
6. A sweeper retries any step left unfinished by a crash or an outage.

## Spike protection

- Per-user token bucket and a per-item admission bucket (the waiting room) in Redis, both answering 429 with `Retry-After`.
- Per-instance cap on in-flight upstream calls (backpressure), 429 when full.
- **Queue-time shedding.** Caddy stamps each request's arrival (`X-Request-Start`); the gateway answers 429 at once for anything that already waited over 500 ms, before doing any work. Caddy holds a bounded pool of connections to the gateway, so a spike queues cheaply in Caddy instead of overflowing the gateway's accept queue.
- **Shedding by priority.** Checkout and payment webhooks are never shed: only buyers holding stock can check out, so that traffic is bounded by the stock, and turning it away would let holds expire unsold. Catalog reads and new reserves are shed first.
- Sold-out items are flagged in Redis for one second, so repeat attempts skip Postgres.
- CloudFront in front: TLS ends at the edge, and public product pages are cached there for about a second (keyed on query string and `API-Version`). Everything else passes through uncached.
- The gateway answers fresh cached catalog pages straight from Redis (one round trip) and calls the catalog only on a miss.
- The catalog serves from its own table and a Redis cache. It never calls inventory, so it stays up when inventory is slow.
- Paginated catalog pages are cached per store version; any stock change bumps the version, retiring every page at once.
- **Cache stampede protection.** During a sale the version changes constantly, so misses are frequent. Concurrent misses in one process share a single query (single-flight). Across instances only the holder of a short Redis lock rebuilds a page, and everyone else gets the last good copy (stale-while-revalidate, kept 60 s). Fresh entries get ±20% TTL jitter so they don't expire together. Checkout's price lookups are single-flighted too.
- If Redis is down, limits fail open and caches are skipped; correctness rests on Postgres alone.

## Trade-offs

- **Postgres row lock vs a Redis counter for stock.** Postgres keeps the stock and the reservation in one transaction, so there is no reconciliation. The cost is a ceiling on throughput for a single hot row, which the waiting room keeps below.
- **Redis Streams vs Kafka.** One less system to run, with consumer groups, acknowledgements and replay. Weaker durability than Kafka; the outbox tables are the durable log, and the read model can be rebuilt from them (`tools.replay_catalog`).
- **Version checks instead of partitioned ordering.** Consumers ignore stale versions, which is simpler than one consumer per partition.
- **One database, schema per service.** Cheaper to run; services still never touch each other's tables.
- **A rule-based copilot vs sending telemetry to a language model.** `explain_errors` checks known failure shapes (dependency down, failing, slow, restarted, traffic jump, payment failures) and shows the queries behind each claim, so its answers can be checked and it needs no outside service. An AI client that connects over MCP can still go further with the raw tools (`query_metrics`, `search_logs`, `trace_request`).

## What breaks first at 10x

Measured on the live deployment (one 2-vCPU server, [`docs/load-test.md`](docs/load-test.md)): with CloudFront serving reads, the opening rush of reserves (which must all reach the server) is the limit; directly, the two cores fill with the gateway and TLS. Inventory and Postgres stay under 35%. So, in order:

1. More cores or a second server for the gateway. It is stateless; limits and the waiting room are already shared through Redis.
2. A real admission queue for reserves instead of shedding retries.
3. Then the single hot stock row: split an item's stock across several rows (buckets) and draw from them in turn, and move admission to a real queue.
