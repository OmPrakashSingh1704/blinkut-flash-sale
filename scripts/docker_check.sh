#!/usr/bin/env bash
# Builds and starts the full stack in Docker with short timeouts, runs every check,
# and tears it down. Used locally and by GitHub Actions.
#
#   scripts/docker_check.sh          # build, check, tear down
#   KEEP=1 scripts/docker_check.sh   # leave the stack running afterwards
set -euo pipefail
cd "$(dirname "$0")/.."

COMPOSE="docker compose -f docker-compose.yml -f docker-compose.check.yml -p blinkut-check"
PYTHON="${PYTHON:-python}"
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
$COMPOSE up -d --build --wait --wait-timeout 180 postgres redis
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

[ "$failed" = 0 ] && echo "== ALL CHECKS PASSED" || echo "== SOME CHECKS FAILED"
exit "$failed"
