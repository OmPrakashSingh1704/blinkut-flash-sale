#!/usr/bin/env bash
# Builds and starts the full stack in Docker with short timeouts, runs every check,
# and tears it down. Used locally and by GitHub Actions.
#
#   scripts/docker_check.sh          # build, check, tear down
#   KEEP=1 scripts/docker_check.sh   # leave the stack running afterwards
set -euo pipefail
cd "$(dirname "$0")/.."

COMPOSE="docker compose -f docker-compose.yml -f docker-compose.check.yml -p blinkut-check"
PYTHON="${PYTHON:-uv run --no-sync python}"  # after `uv sync`
BASE_URL="${BASE_URL:-http://localhost:3000}"
failed=0

cleanup() {
  if [ "$failed" != 0 ]; then
    echo "::group::service logs"; $COMPOSE logs --no-color --tail 200 || true; echo "::endgroup::"
  fi
  [ "${KEEP:-0}" = 1 ] || $COMPOSE down -v --remove-orphans >/dev/null 2>&1 || true
}
trap cleanup EXIT

[ -f .env ] || cp .env.example .env

echo "== building and starting the stack"
$COMPOSE up -d --wait --wait-timeout 180 postgres redis
$COMPOSE up -d --build

echo "== waiting for the gateway"
for _ in $(seq 1 60); do
  if curl -fsS "$BASE_URL/healthz" >/dev/null 2>&1 \
     && curl -fsS -X POST "$BASE_URL/api/eval/setup" -H 'content-type: application/json' \
          -d '{"store_id":"warmup","product_id":"warmup","stock":1,"users":0}' >/dev/null 2>&1; then
    break
  fi
  sleep 2
done

echo "== waiting for the observability stack (it competes for CPU while starting)"
for _ in $(seq 1 60); do
  curl -fsS http://localhost:3007/grafana/api/health >/dev/null 2>&1 && curl -fsS http://localhost:3005/healthz >/dev/null 2>&1 && break
  sleep 2
done
sleep 5

echo "== API checks"
$PYTHON scripts/system_check.py --base-url "$BASE_URL" --fast || failed=1

psql() { $COMPOSE exec -T postgres psql -U postgres -d blinkut -tAc "$1"; }
rcli() { $COMPOSE exec -T redis redis-cli "$@"; }

echo "== event pipeline checks"
unpublished=$(psql "SELECT count(*) FROM inventory.outbox WHERE published_at IS NULL")
notifications=$(psql "SELECT count(*) FROM notify.notifications")
[ "$unpublished" -le 5 ] && echo "PASS  outbox relay: $unpublished events still waiting" \
  || { echo "FAIL  outbox relay: $unpublished events never published"; failed=1; }
[ "$notifications" -ge 1 ] && echo "PASS  notifier: $notifications notifications from checkout events" \
  || { echo "FAIL  notifier: no notifications recorded"; failed=1; }

before=$(rcli XLEN dlq:inventory.events)
rcli XADD inventory.events '*' event 'not json' >/dev/null
for _ in $(seq 1 20); do
  after=$(rcli XLEN dlq:inventory.events); [ "$after" -gt "$before" ] && break; sleep 0.5
done
[ "$after" -gt "$before" ] && echo "PASS  dead-letter queue: a broken event was moved to dlq:inventory.events" \
  || { echo "FAIL  dead-letter queue: broken event not dead-lettered"; failed=1; }

pending=$(rcli XPENDING inventory.events catalog | head -1)
[ "${pending:-0}" -le 5 ] && echo "PASS  catalog consumer: $pending events pending" \
  || { echo "FAIL  catalog consumer: $pending events stuck"; failed=1; }

echo "== replay tool inside the stack"
if $COMPOSE exec -T catalog python -m tools.replay_stream dry-run inventory.events --consumer catalog --limit 20 >/dev/null; then
  echo "PASS  replay dry run against the live stream"
else
  echo "FAIL  replay dry run"; failed=1
fi

echo "== observability"
OPS_TOKEN=check-ops-token-0123456789
OPS_URL=http://localhost:3005/mcp
for _ in $(seq 1 30); do curl -fsS http://localhost:3007/grafana/api/health >/dev/null 2>&1 && break; sleep 2; done
if curl -fsS http://localhost:3007/grafana/api/dashboards/uid/blinkut | grep -q '"uid":"blinkut"'; then
  echo "PASS  grafana: dashboard provisioned and readable without logging in"
else
  echo "FAIL  grafana: dashboard missing"; failed=1
fi
up=$(curl -fsS 'http://localhost:9090/api/v1/query?query=sum(up%7Bjob%3D%22blinkut%22%7D)' | $PYTHON -c "import json,sys; r=json.load(sys.stdin)['data']['result']; print(int(float(r[0]['value'][1])) if r else 0)")
[ "$up" -ge 6 ] && echo "PASS  prometheus: $up of 6 services scraped" || { echo "FAIL  prometheus: only $up services up"; failed=1; }
tools=$($PYTHON scripts/ask_copilot.py --url "$OPS_URL" --token "$OPS_TOKEN" tools | tr -d ' \n')
[ "$(echo "$tools" | grep -o '"' | wc -l)" -ge 12 ] && echo "PASS  copilot: MCP tools listed $tools" || { echo "FAIL  copilot tools: $tools"; failed=1; }
[ "$(curl -s -o /dev/null -w '%{http_code}' -X POST "$OPS_URL")" = 401 ] && echo "PASS  copilot: refuses calls without the token" \
  || { echo "FAIL  copilot: answered without a token"; failed=1; }
logs=0
for _ in $(seq 1 15); do
  logs=$($PYTHON scripts/ask_copilot.py --url "$OPS_URL" --token "$OPS_TOKEN" call search_logs '{"service": "gateway|checkout|inventory", "start": "-15m", "limit": 50}' \
         | $PYTHON -c "import json,sys; print(json.load(sys.stdin)['count'])" 2>/dev/null || echo 0)
  [ "$logs" -gt 0 ] && break; sleep 3
done
[ "$logs" -gt 0 ] && echo "PASS  logs: $logs lines found in Loki through the copilot" || { echo "FAIL  logs: nothing in Loki"; failed=1; }

echo "== chaos: inventory down for 30 s during a sale, then ask the copilot why"
if $PYTHON scripts/chaos_check.py --base-url "$BASE_URL" \
     --stop-cmd "$COMPOSE stop inventory" --start-cmd "$COMPOSE start inventory" \
     --copilot-url "$OPS_URL" --copilot-token "$OPS_TOKEN" \
     --stock 200 --buyers 20 --duration 80 --outage-at 20 --outage 30 --think-max 2.5 --settle 120 --scrape-wait 15; then
  echo "PASS  chaos: recovered with no oversell or stuck orders; copilot named inventory"
else
  echo "FAIL  chaos"; failed=1
fi
stuck_refunds=$(psql "SELECT count(*) FROM checkout.orders WHERE refund_status = 'PENDING' AND updated_at < now() - interval '30 seconds'")
[ "$stuck_refunds" = 0 ] && echo "PASS  refunds: none left pending" || { echo "FAIL  refunds: $stuck_refunds stuck in PENDING"; failed=1; }
oversold=$(psql "SELECT count(*) FROM inventory.stock WHERE available < 0 OR available > total")
[ "$oversold" = 0 ] && echo "PASS  stock rows consistent after the outage" || { echo "FAIL  $oversold stock rows out of range"; failed=1; }

[ "$failed" = 0 ] && echo "== ALL CHECKS PASSED" || echo "== SOME CHECKS FAILED"
exit "$failed"
