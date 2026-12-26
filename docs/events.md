# Event schemas

Events travel on Redis Streams. Each stream entry has one field, `event`, holding this JSON envelope:

```json
{
  "event_id": "uuid",
  "type": "inventory.reserved",
  "schema_version": 1,
  "occurred_at": "2026-12-26T20:00:00.123Z",
  "key": "store_1:prod_9",
  "correlation_id": "uuid of the request that caused it",
  "data": { }
}
```

- `event_id` is unique. Consumers record it to ignore repeats (delivery is at least once).
- `key` is the ordering key: `<store_id>:<product_id>` for inventory, the order id for checkout.
- Events are written to the publishing service's `outbox` table in the same transaction as the state change, then relayed.

## Versioning rules

- Within a `schema_version`, changes are additive only: new fields may appear, existing ones keep their name, type and meaning. Consumers ignore fields they don't know.
- Renaming, removing or changing the meaning of a field is a breaking change: bump `schema_version`, and teach consumers the new version before publishers send it.
- A consumer that receives a version it doesn't support sends the event straight to `dlq:<stream>` with reason `unsupported schema_version N`, rather than retrying or misreading it. Once the consumer supports it, `tools.dlq replay` or `tools.replay_stream apply` re-runs those events.

## Stream `inventory.events` (published by inventory)

| type | data |
|---|---|
| `inventory.stock_set` | `store_id, product_id, available, total, stock_version` |
| `inventory.reserved` | `store_id, product_id, available, total, stock_version, reservation_id, qty` |
| `inventory.released` | `store_id, product_id, available, total, stock_version, reservation_ids[], qty, reason` (`expired` or `order_cancelled`) |
| `inventory.confirmed` | `store_id, product_id, reservation_id, qty` |

`stock_version` goes up by one on every stock change for that item. Consumers apply an event only when its version is newer than what they hold, which gives per-product ordering even if events arrive out of order.

Consumers: `catalog` (read model).

## Stream `checkout.events` (published by checkout)

All types carry the same data: `order_id, user_id, reservation_id, store_id, product_id, qty, amount_paise, status, failure_reason`.

| type | when |
|---|---|
| `order.created` | checkout accepted, payment requested |
| `order.paid` | payment webhook reported success |
| `order.confirmed` | inventory confirmed the units |
| `order.cancelled` | payment failed or timed out, or the hold was gone; units released, refund issued if money moved |

Consumers: `notifier`.

## Dead letters

An event that fails `MAX_DELIVERIES` times (default 5) moves to `dlq:<stream>` with `group`, `source_id` and `reason`. Inspect and replay with `uv run python -m tools.dlq list|replay <stream> [id]`.

## Replaying events

`tools.replay_stream` reads events straight from the stream (or from the outbox, the permanent log), so the production consumer group's position is never touched.

```bash
# What happened to one request, across every inventory event it caused
uv run python -m tools.replay_stream list inventory.events --correlation-id <id>

# What would the catalog do with the events from 20:03 to 20:05? (rolled back, no side effects)
uv run python -m tools.replay_stream dry-run inventory.events --consumer catalog \
    --from 2026-12-27T20:03:00+05:30 --to 2026-12-27T20:05:00+05:30

# Re-run them for real after a fix, including events already processed
uv run python -m tools.replay_stream apply inventory.events --consumer catalog --from ... --reprocess

# Older than Redis keeps? Read the outbox instead
uv run python -m tools.replay_stream list checkout.events --source outbox --key ord_...
```

- `dry-run` applies each event inside one transaction that is always rolled back; cache invalidation and notifications never run.
- `apply` skips side effects unless `--with-side-effects` is given, so a replay doesn't re-send customer notifications.
- Without `--reprocess`, events a consumer already handled are reported as "already processed". With it, they run again; the catalog still ignores any event older than the stock version it holds.

## Payment webhook (inbound)

`POST /api/payments/webhook`, header `X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`, rejected if older than 5 minutes.

```json
{ "id": "evt_...", "type": "payment.succeeded", "order_id": "ord_...", "payment_id": "pay_...", "amount_paise": 9900 }
```

`type` is `payment.succeeded` or `payment.failed`. Repeated deliveries of the same `id` are ignored.
