# Blinkut Flash Sale

Zero-oversell inventory and checkout for a festival flash sale: 500 dark stores, 50,000 units of 20 products, thousands of requests per second.

**Live, on four 2-vCPU AWS servers:** about **315 checkouts/s** (every buyer reserving and paying) with **0 errors in 274,832 requests** and **0 units oversold**. On one server: 18,284 requests/s for a single hot item. Details in [`docs/load-test.md`](docs/load-test.md).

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

The API is at `http://localhost:3000`, interactive OpenAPI docs at `http://localhost:3000/docs`, Prometheus at `http://localhost:9090`, the Grafana dashboard at `http://localhost:3007/grafana/`, and the ops copilot's MCP server at `http://localhost:3005/mcp` (bearer `OPS_TOKEN`).

The specs are also checked in under `docs/openapi/` (`gateway.json` is the public API; the others are the internal routes). Regenerate them after changing a route with `uv run python -m tools.export_openapi`; a test fails if they are out of date.

Without Docker ([uv](https://docs.astral.sh/uv/), a Postgres and a Redis you run yourself). Dependencies are pinned in `uv.lock`; `uv sync` installs them into `.venv` (Python 3.13), with the load-test tools in the `dev` group:

```bash
uv sync
uv run python -m tools.migrate
uv run uvicorn blinkut.gateway.app:app --port 3000   # and likewise catalog 3001, inventory 3002,
                                                     # checkout 3003, payment_mock 3004
uv run python -m blinkut.notifier.main
```

## Deploy (AWS)

**Live:** https://d2g91dbyo2ja5t.cloudfront.net (CloudFront; the server is also reachable directly at https://13-55-167-159.sslip.io). Dashboard: https://d2g91dbyo2ja5t.cloudfront.net/grafana/ (read-only, no login). Ops copilot (MCP): https://d2g91dbyo2ja5t.cloudfront.net/mcp, with the `OPS_TOKEN` from the server's `.env`.

Four servers in `ap-southeast-2` (the only region this account's organization allows), running the same Compose stack split by role:

| Machine | Runs | Compose override |
|---|---|---|
| 1. db (`c7i-flex.large`, 2 vCPU, 4 GB) | Postgres alone | `docker-compose.role-db.yml` |
| 2. app × 2 (`m7i-flex.large`, 2 vCPU, 8 GB each) | gateway, catalog, inventory, checkout, notifier (several processes each for the busy ones); Caddy sends each request to the gateway with fewer in flight, and each gateway calls its own server's services | `docker-compose.role-app.yml` |
| 3. edge (`t3.small`, public address) | Caddy (automatic HTTPS on an `sslip.io` name for the Elastic IP), Redis, the payment mock (it stands in for an outside provider; webhooks go back to the server that created the order), Prometheus, Loki, Grafana, the ops copilot | `docker-compose.role-edge.yml` |

All servers run one image, `blinkut-app`, built from a multi-stage `Dockerfile`: the build stage installs the locked dependencies with uv, and the runtime stage copies only the virtual environment and the code. The deploy script builds on every server at the same time, then starts both app servers together (about 3½ minutes end to end). Containers keep their service names; `extra_hosts` points them at the other machines' private addresses. Only these servers can reach each other (security group `blinkut-internal`); the database and app servers take no traffic from the internet. With the AWS CLI configured:

```bash
IP=$(bash deploy/aws_provision.sh)        # key pair, web security group, the edge server, Elastic IP (re-runnable)
DB=$(INSTANCE_TYPE=c7i-flex.large bash deploy/aws_provision_role.sh db)
APP=$(INSTANCE_TYPE=m7i-flex.large bash deploy/aws_provision_role.sh app)
APP2=$(INSTANCE_TYPE=m7i-flex.large bash deploy/aws_provision_role.sh app2)  # optional second app server
EDGE_INSTANCE=<edge instance id> DB_INSTANCE=$DB APP_INSTANCE=$APP APP2_INSTANCE=$APP2 \
  bash deploy/aws_deploy_cluster.sh "$IP"  # pull main, generate secrets, start every server, wait for HTTPS
uv run python scripts/system_check.py --base-url "https://${IP//./-}.sslip.io"
```

Everything also runs on one server: `bash deploy/aws_deploy.sh "$IP"` after `aws_provision.sh`.

`docker-compose.prod.yml` publishes only Caddy (80/443), binds Prometheus to localhost, and caps memory for a 2 GB machine (with 2 GB swap). Caddy compresses responses (zstd or gzip) and routes `/grafana` and `/mcp`; the deploy script generates `OPS_TOKEN` and the Grafana admin password on the server.

CloudFront sits in front: TLS ends at the edge (Mumbai for users in India), and public product pages are cached there for about a second, keyed on the query string and `API-Version`. Every other route passes through uncached with all headers and the raw body, so auth, `Idempotency-Key` and webhook signatures work unchanged. The configuration is in `deploy/cloudfront/` (`aws cloudfront create-cache-policy` / `create-distribution` with those files).

SSH is not open to the internet. It goes through an EC2 Instance Connect Endpoint, which tunnels over HTTPS with your AWS credentials, so it works from any network: `SSH_PROXY="aws ec2-instance-connect open-tunnel --instance-id <id>" bash deploy/aws_deploy.sh <ip>`.

### Kubernetes (Helm, with autoscaling)

`deploy/helm/blinkut` runs the same image on Kubernetes:
- One Deployment and Service per service, with health probes and a PodDisruptionBudget.
- Migrations in an init container; safe across many pods because `tools.migrate` holds an advisory lock.
- Generated secrets, kept across upgrades.
- An optional ingress, plus single-replica Postgres and Redis for trying it out (point `databaseUrl` / `redisUrl` at managed ones in production).
- **HorizontalPodAutoscalers** for gateway, catalog, inventory, checkout and notifier, on CPU. They scale up fast (double, or 4 pods, every 15 s) and down slowly (5 minutes), because a flash sale arrives in seconds and comes in waves.

```bash
docker build -t <registry>/blinkut-app:1.0 . && docker push <registry>/blinkut-app:1.0
helm install sale deploy/helm/blinkut --set image.repository=<registry>/blinkut-app --set image.tag=1.0
kubectl get pods,hpa -l app.kubernetes.io/instance=sale
```

Checked on a local k3s cluster (Kubernetes 1.31):
- `helm lint` passes, and kubeconform finds all 29 objects valid.
- All 12 pods started, and `scripts/system_check.py` passed 6/6 against the cluster.
- Under load from a pod inside the cluster, the gateway's autoscaler went from 2 to 3, then 7, then 10 pods (its maximum) within 45 s.

The live deployment stays on the EC2 servers above.

## Test logins

There are no fixed accounts. Create users and stock in one call (needs `EVAL_ENABLED=1`):

```bash
curl -X POST localhost:3000/api/eval/setup -H 'content-type: application/json' \
  -d '{"store_id":"store_1","product_id":"prod_1","stock":100,"users":3}'
```

It returns `{"users":[{"id":"usr_...","token":"..."}]}`. Send the token as `Authorization: Bearer <token>`.

The live deployment is seeded with the brief's catalog: `store_1` … `store_500`, each with `prod_1` … `prod_20`, 5 units each (`uv run python loadtest/seed_catalog.py --host <url> --prefix "" --users 0 --out seed.json`). For example:

```bash
curl https://d2g91dbyo2ja5t.cloudfront.net/api/stores/store_1/products
TOKEN=$(curl -s -X POST https://d2g91dbyo2ja5t.cloudfront.net/api/eval/setup -H 'content-type: application/json' \
  -d '{"store_id":"store_1","product_id":"prod_1","stock":5,"users":1}' | python -c "import sys,json; print(json.load(sys.stdin)['users'][0]['token'])")
curl -X POST https://d2g91dbyo2ja5t.cloudfront.net/api/cart/reserve -H "Authorization: Bearer $TOKEN" \
  -H 'content-type: application/json' -d '{"store_id":"store_1","product_id":"prod_1","qty":1}'
```

## API

| Method | Path | Notes |
|---|---|---|
| GET | `/api/stores/:storeId/products` | `?limit=50&cursor=` paginated; cached |
| POST | `/api/cart/reserve` | `{"store_id","product_id","qty"}` → 201 `{"reservation_id"}`; 409 sold out (with `alternatives`: the nearest stores that still have it); 429 + `Retry-After`. Optional `"nearest_if_sold_out": true` reserves at the nearest store with stock instead |
| POST | `/api/checkout` | `{"reservation_id"}` + `Idempotency-Key` header → order |
| POST | `/api/payments/webhook` | signed with `X-Signature` |
| GET | `/api/orders/:id` | `CONFIRMED` once paid |
| POST | `/api/eval/setup` | test hook, only with `EVAL_ENABLED=1` |
| GET | `/api/v1/live` | the live sale: stock per store, sell-out forecast, suggested transfers and restocks (public, read-only) |
| GET | `/warroom` | the war room: a live map of the sale ([live](https://d2g91dbyo2ja5t.cloudfront.net/warroom)); map tiles use `CARTO_API_KEY` if set (deploy with `CARTO_API_KEY=... bash deploy/aws_deploy_cluster.sh ...`; it is kept in the servers' `.env`) |

**Versioning.** Every route is served at `/api/v1/...` and at `/api/...`; the unversioned paths are kept because the contract fixes them, and they mean v1. Every response carries `API-Version: 1`. A client can send `API-Version` to ask for a version; one we don't serve gets 400 `UNSUPPORTED_API_VERSION`. A breaking change would add `/api/v2` alongside v1.

To force a payment outcome while testing, send `X-Mock-Payment: succeed | fail | drop` on checkout.

## Tests

```bash
TEST_DATABASE_URL=postgresql://... uv run python -m unittest discover -s tests -v
uv run locust -f loadtest/locustfile.py --headless -u 2000 -r 200 -t 2m --host http://localhost:3000
psql -v store=store_1 -v product=<id printed by locust> -f loadtest/verify_oversell.sql
```

The concurrency tests hammer one item with 600 simultaneous buyers and check that exactly the stocked number succeed.

### Load test on the live deployment

**Checkout, from one server to four** (the same test each time: 4,200 buyers who each reserve, check out and pay; 2,000 items; 4 min):

| Step | Checkouts/s | Error rate | Oversell |
|---|---|---|---|
| One `t3.small` | 24 | 1.55% | 0 |
| Split into Postgres / services / edge (3 × `t3.small`) | 65 | 0.108% | 0 |
| Two app servers, bigger database server | ~215 | 0.003% | 0 |
| Payment mock off the app servers; order in one statement | 272 | 0.000% | 0 |
| One SQL statement per step, half the Redis calls | **315** | **0.000%** (0 of 274,832) | **0** |

**Earlier, on one `t3.small`:**

| Run | Requests/s | p95 | Error rate | Units sold | Oversell |
|---|---|---|---|---|---|
| Flash sale at scale: 3,600 buyers, 500 units, 3 min | **11,540** | 230 ms | 0.000% | 485 / 500 | 0 |
| Ceiling: 10,500 buyers, 500 units, 3 min | **18,284** | 250 ms | 0.004% | 490 / 500 | 0 |
| The brief's sale: 3,600 buyers, 500 stores × 20 products × 5 units, 3 min | 1,259 (4 in 5 reach the server) | 1.3 s | 0.012% | 3,061 / 50,000 over 3 runs | 0 of 10,000 items |
| Flash spike: 2,000 buyers, 500 units | 2,139 | 1.2 s | 0.01% | 478 / 500 | 0 |
| Sustained: 300 buyers | 1,130 | 220 ms | 0.00% | — | 0 |

These ran on one 2-vCPU `t3.small` behind CloudFront, with load generated from AWS machines in the same region (3 machines for the 3,600-buyer hot-item run, 7 for the others). The hot-item runs are mostly product-page reads that CloudFront answers; in the brief's sale hundreds of pages change constantly, so most requests reach the server. Setup, the database check, and the problems the test found and how each was fixed: [`docs/load-test.md`](docs/load-test.md).

## Feature status

| Requirement | Status |
|---|---|
| M1 Services, OpenAPI, event schemas, auth | Done: OpenAPI for every service in `docs/openapi/` (public API in `gateway.json`); events in `docs/events.md`; JWT bearer auth for clients; `x-internal-token` required on every internal route |
| M2 Reserve / confirm / release with TTL, zero oversell | Done, covered by concurrency tests |
| M3 Checkout saga, mock provider, compensation, idempotency | Done; each step, with its event, is one SQL statement and one commit; 315 checkouts/s with 0 errors on the live deployment |
| M4 Outbox, idempotent consumers, per-product ordering, replay | Done (`tools.replay_catalog`) |
| M5 Rate limit, waiting room, backpressure, caching | Done; overload sheds by queue time, never checkout or webhooks |
| M6 Load test | Done, on the live deployment: checkout at **315 checkouts/s**, 0 errors, 0 oversell (four servers); **11,540 requests/s** with 3,600 buyers, **0 errors**, p95 230 ms, **0 oversell**; ceiling **18,284 requests/s** at 0.004% errors; the brief's 500-store sale at 3,600 buyers: 0.012% errors, 0 oversell across 10,000 items. Details: [`docs/load-test.md`](docs/load-test.md) |
| M7 Correlated logs, RED metrics | Done: JSON logs with correlation ids shipped to Loki; RED, dependency and business metrics in Prometheus |
| M7 Dashboard, ops copilot / MCP server | Done: Grafana dashboard; MCP server with `explain_errors`, `service_health`, `query_metrics`, `search_logs`, `trace_request`, `order_timeline`. [`docs/observability.md`](docs/observability.md) |
| G1 Chaos test | Done: `scripts/chaos_check.py` stops inventory mid-sale; runs in CI, and passed on the live deployment (60 s outage, **0 oversell**, every order settled, copilot named inventory as the cause) |
| G2 Dead-letter queue and replay tool | Done (`tools.dlq`, `tools.replay_stream`) |
| Alerts | Done: 11 Prometheus rules (`ops/alerts.yml`, including a Postgres oversell check every 15 s), shown in Grafana and through the copilot's `firing_alerts`. [`docs/observability.md`](docs/observability.md#alerts) |
| Bonus: nearest store | Done, as "never lose a sale": a sold-out 409 lists the nearest stores that have the item (Redis GEO), and `nearest_if_sold_out` reserves there instead |
| Bonus: restock from sales velocity | Done: per-item velocity over the last minute, sell-out forecast, transfers between nearby stores first, restock for the rest; on the war room (`/warroom`), in Grafana and as an alert. Redis only |
| Bonus: Kubernetes / Helm | Done: `deploy/helm/blinkut` with autoscaling; installed and checked on k3s |

## AI usage log

I used an AI coding assistant (Claude Code) throughout, as a pair programmer: it wrote code, tests and scripts to my instructions, ran them, and reported results; I made the design calls and reviewed what went in.

| Area | What the assistant did | What I decided or changed |
|---|---|---|
| Brief and scaffolding | Read the brief, listed the required endpoints, scaffolded the services | Python and FastAPI; one models file per service, services used through single instances |
| Correctness | Wrote the conditional reserve `UPDATE`, saga, outbox and the concurrency tests | Asked for cache-stampede protection, the saga, rate limiting and idempotency to be covered explicitly; questioned read replicas, gRPC vs HTTP and replayability, which led to the stream replay and DLQ tools |
| API | Added versioning and OpenAPI export | Asked for API versioning |
| Deployment | Wrote the Docker, Caddy and AWS scripts, ran the deploys | Chose AWS, the instance size and region, kept everything in one repo |
| Performance | Ran the load tests, profiled (py-spy, pprof) and proposed fixes; each fix in `docs/load-test.md` came from a measurement | Set the targets (7k, then 30k requests/s), chose which fixes to apply, asked for gzip, connection reuse and the brief's multi-store scenario |
| Observability | Built the dashboard, the ops copilot (MCP server) and the chaos test | Asked for a hoverable request-rate graph and CloudFront's numbers in Grafana |
| Scaling checkout | Profiled checkout (py-spy, Postgres wait events); split the stack across servers; wrote the single-statement SQL, the combined Lua gate and the deploy changes; ran each load test | Asked for the checkout profile, a multi-stage image built once, a second app server, the instance types, the payment mock on the edge, uuid7 ids, TTL jitter, parallel builds; set the list of cuts (one statement per step, half the Redis calls, `hiredis`, orjson) |
| Alerts, Kubernetes, live sale | Wrote the alert rules, the Helm chart, the sold-out fallback, the forecast and rebalancing, and the war-room page; ran the chart on a local k3s cluster | Approved alerts and the Helm chart; turned down the plain nearest-store and restock endpoints as too ordinary and chose the war room, the forecast with rebalancing, and "never lose a sale"; decided the war room reads Redis only |
| Bugs it found by testing | Missing `raise_for_status` breaking refunds (chaos test), a broken Vector config, double-counted errors in the copilot; later Redis filling with stream entries, catalog batch deadlocks, Postgres not restarting after a resize, a keep-alive race | — |

Every result quoted in this repository was measured, not estimated; the commands to reproduce them are in `docs/load-test.md`.
