# Blinkut Flash Sale

Zero-oversell inventory and checkout for a festival flash sale: 500 dark stores, 50,000 units of 20 products, thousands of requests per second.

Services: **gateway**, **catalog** (read model), **inventory** (source of truth), **checkout** (saga), **payment-mock**, **notifier**. Postgres, with Redis Streams as the event backbone. See [ARCHITECTURE.md](ARCHITECTURE.md) and [docs/events.md](docs/events.md).

## Code layout

Every service has the same shape:

```
blinkut/<service>/
  schemas.py      all Pydantic models (requests, responses, event data) for the service
  repository.py   SQL only; methods take a connection, so the service owns transactions
  service.py      business logic in service classes
  app.py          routes only: validate input, call the service object
```

Shared infrastructure is in `blinkut/common/`: `Settings`, `Database`, `RedisClient`, `ServiceClient`, `Outbox`, `StreamConsumer`, `TokenService`, `WebhookSigner`, `Metrics`, `Logger`.

Every class uses the `Singleton` metaclass (`blinkut/common/singleton.py`), so calling a class again returns the same object. Each module exposes that object (`db`, `redis`, `settings`, `inventory_service`, ...) and the rest of the code uses it.

## Run it

```bash
cp .env.example .env        # then change the secrets
docker compose up --build
```

The API is at `http://localhost:3000`, interactive OpenAPI docs at `http://localhost:3000/docs`, Prometheus at `http://localhost:9090`.

The specs are also checked in under `docs/openapi/` (`gateway.json` is the public API; the others are the internal routes). Regenerate them after changing a route with `python -m tools.export_openapi`; a test fails if they are out of date.

Without Docker (Python 3.13, a Postgres and a Redis you run yourself):

```bash
python -m venv .venv && .venv/bin/pip install -r requirements-dev.txt
python -m tools.migrate
uvicorn blinkut.gateway.app:app --port 3000      # and likewise catalog 3001, inventory 3002,
                                                 # checkout 3003, payment_mock 3004
python -m blinkut.notifier.main
```

## Deploy (AWS)

One `t3.small` in `ap-southeast-2` (the only region this account's organization allows) running the same Compose stack behind Caddy (automatic HTTPS on an `sslip.io` name for the Elastic IP). With the AWS CLI configured:

```bash
IP=$(bash deploy/aws_provision.sh)   # key pair, security group, instance, Elastic IP (re-runnable)
bash deploy/aws_deploy.sh "$IP"      # pull main, generate secrets on the server, start, wait for HTTPS
python scripts/system_check.py --base-url "https://${IP//./-}.sslip.io"
```

`docker-compose.prod.yml` publishes only Caddy (80/443), binds Prometheus to localhost, and caps memory for a 2 GB machine (with 2 GB swap).

## Test logins

There are no fixed accounts. Create users and stock in one call (needs `EVAL_ENABLED=1`):

```bash
curl -X POST localhost:3000/api/eval/setup -H 'content-type: application/json' \
  -d '{"store_id":"store_1","product_id":"prod_1","stock":100,"users":3}'
```

It returns `{"users":[{"id":"usr_...","token":"..."}]}`. Send the token as `Authorization: Bearer <token>`.

## API

| Method | Path | Notes |
|---|---|---|
| GET | `/api/stores/:storeId/products` | `?limit=50&cursor=` paginated; cached |
| POST | `/api/cart/reserve` | `{"store_id","product_id","qty"}` → 201 `{"reservation_id"}`; 409 sold out; 429 + `Retry-After` |
| POST | `/api/checkout` | `{"reservation_id"}` + `Idempotency-Key` header → order |
| POST | `/api/payments/webhook` | signed with `X-Signature` |
| GET | `/api/orders/:id` | `CONFIRMED` once paid |
| POST | `/api/eval/setup` | test hook, only with `EVAL_ENABLED=1` |

**Versioning.** Every route is served at `/api/v1/...` and at `/api/...`; the unversioned paths are kept because the contract fixes them, and they mean v1. Every response carries `API-Version: 1`. A client can send `API-Version` to ask for a version; one we don't serve gets 400 `UNSUPPORTED_API_VERSION`. A breaking change would add `/api/v2` alongside v1.

To force a payment outcome while testing, send `X-Mock-Payment: succeed | fail | drop` on checkout.

## Tests

```bash
TEST_DATABASE_URL=postgresql://... python -m unittest discover -s tests -v
locust -f loadtest/locustfile.py --headless -u 2000 -r 200 -t 2m --host http://localhost:3000
```

The concurrency tests hammer one item with 600 simultaneous buyers and check that exactly the stocked number succeed.

## Feature status

| Requirement | Status |
|---|---|
| M1 Services, OpenAPI, event schemas, auth | Done: OpenAPI for every service in `docs/openapi/` (public API in `gateway.json`); events in `docs/events.md`; JWT bearer auth for clients; `x-internal-token` required on every internal route |
| M2 Reserve / confirm / release with TTL, zero oversell | Done, covered by concurrency tests |
| M3 Checkout saga, mock provider, compensation, idempotency | Done |
| M4 Outbox, idempotent consumers, per-product ordering, replay | Done (`tools.replay_catalog`) |
| M5 Rate limit, waiting room, backpressure, caching | Done |
| M6 Load test | Script done; results to be added after running on the deployment |
| M7 Correlated logs, RED metrics | Done |
| M7 Dashboard, ops copilot / MCP server | Not started |
| G1 Chaos test | Not started |
| G2 Dead-letter queue and replay tool | Done (`tools.dlq`, `tools.replay_stream`) |
| Bonus | Not started |
