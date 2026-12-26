# Checks

| Script | What it does |
|---|---|
| `docker_check.sh` | Builds and starts the whole stack in Docker with short timeouts (`docker-compose.check.yml`), runs every check below plus event-pipeline checks (outbox relay, notifier, dead-letter queue, replay tool), then tears it down. `KEEP=1` leaves it running. |
| `system_check.py` | End-to-end checks through the public API against any deployment: `--base-url https://...`. `--fast` adds the time-based checks and assumes the short timeouts of the check config. |

What `system_check.py` covers: versioning, zero oversell under concurrency, the catalog read model catching up from events, caching and pagination, the checkout saga with idempotent retries, failed-payment compensation, signed and duplicate webhooks, and with `--fast` the rate limit, waiting room, payment timeout with a late payment, and hold expiry.
