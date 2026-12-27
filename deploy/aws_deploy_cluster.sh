#!/usr/bin/env bash
# Deploys the latest main to the three-server layout and waits until it answers over HTTPS.
#   EDGE_INSTANCE=i-... DB_INSTANCE=i-... APP_INSTANCE=i-... bash deploy/aws_deploy_cluster.sh <edge-public-ip>
# Machine 1 (db): Postgres. Machine 2 (app): the services. Machine 3 (edge, the public
# address): Caddy, Redis, metrics, logs, Grafana, the copilot. See docker-compose.role-*.yml.
# SSH_PROXY, if set, is the ProxyCommand for every server, with %i for the instance id
# (e.g. an EC2 Instance Connect endpoint).
# APP2_INSTANCE, if set, is a second app server running the same services: Caddy spreads
# requests over both gateways, and each server's gateway calls its own services.
#
# The first run on a server that used to run everything (aws_deploy.sh) moves its data:
# if machine 1's database is empty, the edge server's Postgres is copied to it, and the
# edge server's copies of the moved services are stopped. Its Postgres volume is kept.
set -euo pipefail
IP="${1:?usage: aws_deploy_cluster.sh <edge-public-ip>}"
: "${EDGE_INSTANCE:?}" "${DB_INSTANCE:?}" "${APP_INSTANCE:?}"
export AWS_DEFAULT_REGION="${AWS_REGION:-ap-southeast-2}"  # the only region the account's organization allows
AWS="${AWS:-aws}"
KEY_FILE="${KEY_FILE:-$HOME/.ssh/blinkut-aws.pem}"
HOST="${IP//./-}.sslip.io"

private_ip() { $AWS ec2 describe-instances --instance-ids "$1" --query 'Reservations[0].Instances[0].PrivateIpAddress' --output text; }
EDGE_IP=$(private_ip "$EDGE_INSTANCE") DB_IP=$(private_ip "$DB_INSTANCE") APP_IP=$(private_ip "$APP_INSTANCE")
ssh_cmd() {  # instance-id address
  local proxy="${SSH_PROXY:-}"
  SSH_WORDS=(ssh -i "$KEY_FILE" -o StrictHostKeyChecking=accept-new -o ConnectTimeout=20 -o LogLevel=ERROR)
  [ -n "$proxy" ] && SSH_WORDS+=(-o "ProxyCommand=${proxy//%i/$1}")
  SSH_WORDS+=("ubuntu@$2")
}
ssh_cmd "$EDGE_INSTANCE" "$IP"; EDGE=("${SSH_WORDS[@]}")
ssh_cmd "$DB_INSTANCE" "$DB_IP"; DB=("${SSH_WORDS[@]}")
ssh_cmd "$APP_INSTANCE" "$APP_IP"; APP=("${SSH_WORDS[@]}")
APP2_IP=""; APPS=(APP)
if [ -n "${APP2_INSTANCE:-}" ]; then
  APP2_IP=$(private_ip "$APP2_INSTANCE"); ssh_cmd "$APP2_INSTANCE" "$APP2_IP"; APP2=("${SSH_WORDS[@]}"); APPS+=(APP2)
fi
BASE="sudo docker compose -f docker-compose.yml -f docker-compose.prod.yml"
echo "== edge $EDGE_IP ($IP), db $DB_IP, app $APP_IP${APP2_IP:+ and $APP2_IP}"

for name in EDGE DB "${APPS[@]}"; do
  declare -n box=$name
  for _ in $(seq 1 60); do "${box[@]}" test -f .bootstrap-done 2>/dev/null && break; sleep 10; done
  "${box[@]}" test -f .bootstrap-done || { echo "$name: first-boot setup never finished" >&2; exit 1; }
  "${box[@]}" 'cd ~/app && git fetch -q origin main && git reset -q --hard origin/main'
done

echo "== settings (.env) on the edge server, copied to the others"
# ssh joins its arguments into one command line: quote them, or empty ones vanish.
# CARTO_API_KEY (optional): the war room's basemap key. Kept in the servers' .env, never in git.
"${EDGE[@]}" bash -s -- "$(printf '%q ' "$HOST" "${PUBLIC_URL:-}" "$EDGE_IP" "$DB_IP" "$APP_IP" "$APP2_IP" "${CARTO_API_KEY:-}")" <<'REMOTE'
set -euo pipefail
HOST="$1"; PUBLIC_URL="$2"; EDGE_IP="$3"; DB_IP="$4"; APP_IP="$5"; APP2_IP="$6"; CARTO_API_KEY="${7:-}"
cd ~/app
if [ ! -f .env ]; then
  # Secrets are generated on the servers and never leave them.
  cp .env.example .env
  sed -i "s/^JWT_SECRET=.*/JWT_SECRET=$(openssl rand -hex 32)/; s/^INTERNAL_TOKEN=.*/INTERNAL_TOKEN=$(openssl rand -hex 32)/" .env
  echo "QUIET_REQUEST_LOGS=1" >> .env
fi
grep -q '^SITE_ADDRESS=' .env && sed -i "s/^SITE_ADDRESS=.*/SITE_ADDRESS=$HOST/" .env || echo "SITE_ADDRESS=$HOST" >> .env
grep -q '^EVAL_ENABLED=1' .env || echo "EVAL_ENABLED=1" >> .env
if [ -n "$CARTO_API_KEY" ]; then
  [[ "$CARTO_API_KEY" =~ ^[A-Za-z0-9_-]{8,128}$ ]] || { echo "CARTO_API_KEY has unexpected characters" >&2; exit 1; }
  sed -i '/^CARTO_API_KEY=/d' .env; echo "CARTO_API_KEY=$CARTO_API_KEY" >> .env
fi
grep -q '^OPS_TOKEN=[0-9a-f]\{48\}$' .env || { sed -i '/^OPS_TOKEN=/d' .env; echo "OPS_TOKEN=$(openssl rand -hex 24)" >> .env; }
grep -q '^GRAFANA_ADMIN_PASSWORD=[0-9a-f]\{24\}$' .env || { sed -i '/^GRAFANA_ADMIN_PASSWORD=/d' .env; echo "GRAFANA_ADMIN_PASSWORD=$(openssl rand -hex 12)" >> .env; }
PUBLIC="${PUBLIC_URL:-https://$HOST}"
sed -i '/^GRAFANA_ROOT_URL=/d; /^EDGE_PRIVATE_IP=/d; /^DB_PRIVATE_IP=/d; /^APP_PRIVATE_IP=/d; /^GATEWAYS=/d' .env
printf 'GRAFANA_ROOT_URL=%s\nEDGE_PRIVATE_IP=%s\nDB_PRIVATE_IP=%s\nAPP_PRIVATE_IP=%s\n' "${PUBLIC%/}/grafana/" "$EDGE_IP" "$DB_IP" "$APP_IP" >> .env
# Caddy's gateways, and Prometheus's targets on the second app server (by address).
mkdir -p ops/extra-targets && rm -f ops/extra-targets/*.json
if [ -n "$APP2_IP" ]; then
  echo "GATEWAYS=gateway:3000 $APP2_IP:3000" >> .env
  printf '[%s]\n' "$(for sp in gateway:3000 catalog:3001 inventory:3002 checkout:3003 notifier:3006; do
    printf '{"targets":["%s:%s"],"labels":{"service":"%s"}},' "$APP2_IP" "${sp#*:}" "${sp%%:*}"; done | sed 's/,$//')" > ops/extra-targets/app2.json
fi
REMOTE
for name in DB "${APPS[@]}"; do  # server to server: the secrets are never printed or stored here
  declare -n box=$name
  own=$APP_IP; [ "$name" = APP2 ] && own=$APP2_IP  # each app server publishes its ports on its own address
  "${EDGE[@]}" cat app/.env | sed "s/^APP_PRIVATE_IP=.*/APP_PRIVATE_IP=$own/" | "${box[@]}" 'install -m 600 /dev/stdin app/.env'
done

echo "== machine 1: Postgres"
"${DB[@]}" "cd ~/app && $BASE -f docker-compose.role-db.yml up -d --wait postgres"

# One-time move from a single-server deployment: copy the data if machine 1 is empty.
if "${EDGE[@]}" "sudo docker ps -q -f name=app-postgres-1 | grep -q ." \
   && [ "$("${DB[@]}" "sudo docker exec app-postgres-1 psql -U postgres -d blinkut -tAc \"select count(*) from information_schema.tables where table_schema='inventory'\"")" = 0 ]; then
  echo "== moving the data: stopping the services on the edge server, copying Postgres to machine 1"
  "${EDGE[@]}" "cd ~/app && $BASE stop gateway catalog inventory checkout payment-mock notifier ops"
  "${EDGE[@]}" "sudo docker exec app-postgres-1 pg_dump -U postgres -d blinkut -Fc" \
    | "${DB[@]}" "sudo docker exec -i app-postgres-1 pg_restore -U postgres -d blinkut --no-owner --exit-on-error"
  "${DB[@]}" "sudo docker exec app-postgres-1 psql -U postgres -d blinkut -c 'ANALYZE'" >/dev/null
fi

# Run one command on several servers at once; fail if any of them fails.
on_all() {  # "command" name...
  local cmd=$1 pids=() name; shift
  for name in "$@"; do
    declare -n box=$name
    ("${box[@]}" "$cmd" 2>&1 | sed "s/^/[$name] /") &  # pipefail: the server's status, not sed's
    pids+=($!)
  done
  local failed=0 pid
  for pid in "${pids[@]}"; do wait "$pid" || failed=1; done
  return $failed
}

echo "== building the image on every server at once"
# One image for every service, built by "migrate" (see docker-compose.yml).
on_all "cd ~/app && $BASE build -q migrate" "${APPS[@]}" EDGE

echo "== the app servers, together"
# Each runs the migrations first; a lock lets only one apply them (tools/migrate.py).
# The payment mock runs on the edge server (removed here if an older layout had it).
on_all "cd ~/app && ($BASE rm -sf payment-mock >/dev/null 2>&1; true) && $BASE -f docker-compose.role-app.yml up -d gateway catalog inventory checkout notifier vector && sudo docker image prune -f >/dev/null" "${APPS[@]}"

echo "== machine 3: edge"
"${EDGE[@]}" bash -s <<'REMOTE'
set -euo pipefail
cd ~/app
BASE="sudo docker compose -f docker-compose.yml -f docker-compose.prod.yml"
# What moved to the other machines (a no-op once they are gone). The Postgres volume stays.
$BASE rm -sf gateway catalog inventory checkout notifier migrate postgres >/dev/null 2>&1 || true
EDGE="$BASE -f docker-compose.role-edge.yml"
$EDGE up -d caddy redis prometheus loki grafana ops payment-mock vector
# These read config files mounted from the repo, which `up` doesn't notice.
$EDGE restart caddy grafana prometheus loki vector
sudo docker image prune -f >/dev/null
REMOTE

echo "== waiting for https://$HOST to answer"
for _ in $(seq 1 40); do
  curl -fsS "https://$HOST/healthz" >/dev/null 2>&1 && { echo "LIVE: https://$HOST"; exit 0; }
  sleep 5
done
echo "not answering yet over HTTPS" >&2
exit 1
