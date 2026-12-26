#!/usr/bin/env bash
# Deploys the latest main to the server and waits until it answers over HTTPS.
#   bash deploy/aws_deploy.sh <public-ip>
# Two servers (the payment provider stand-in, metrics and logs on a second one, made by
# aws_provision_obs.sh): set OBS_INSTANCE to its instance id, and OBS_SSH_PROXY if SSH goes
# through an EC2 Instance Connect endpoint ("%i" is replaced with the instance id).
set -euo pipefail
IP="${1:?usage: aws_deploy.sh <public-ip>}"
KEY_FILE="${KEY_FILE:-$HOME/.ssh/blinkut-aws.pem}"
HOST="${IP//./-}.sslip.io"
SSH=(ssh -i "$KEY_FILE" -o StrictHostKeyChecking=accept-new -o ConnectTimeout=20 ${SSH_PROXY:+-o "ProxyCommand=$SSH_PROXY"} "ubuntu@$IP")
PRIVATE_IP_CMD="ip -4 route get 1.1.1.1 | grep -oP 'src \\K\\S+'"
APP_PRIVATE_IP="" OBS_PRIVATE_IP=""
if [ -n "${OBS_INSTANCE:-}" ]; then
  export AWS_DEFAULT_REGION="${AWS_REGION:-ap-southeast-2}"  # the only region the account's organization allows
  OBS_PRIVATE_IP=$(${AWS:-aws} ec2 describe-instances --instance-ids "$OBS_INSTANCE" \
                   --query 'Reservations[0].Instances[0].PrivateIpAddress' --output text)
  OBS_PROXY="${OBS_SSH_PROXY//%i/$OBS_INSTANCE}"
  OBS_SSH=(ssh -i "$KEY_FILE" -o StrictHostKeyChecking=accept-new -o ConnectTimeout=20 ${OBS_PROXY:+-o "ProxyCommand=$OBS_PROXY"} "ubuntu@$OBS_PRIVATE_IP")
  APP_PRIVATE_IP=$("${SSH[@]}" "$PRIVATE_IP_CMD")
  echo "== two servers: app $APP_PRIVATE_IP, obs $OBS_PRIVATE_IP ($OBS_INSTANCE)"
fi

echo "== waiting for first-boot setup (Docker install) to finish"
for _ in $(seq 1 60); do
  "${SSH[@]}" test -f .bootstrap-done 2>/dev/null && break
  sleep 10
done
"${SSH[@]}" test -f .bootstrap-done || { echo "bootstrap never finished; check /var/log/cloud-init-output.log" >&2; exit 1; }

echo "== deploying to https://$HOST"
"${SSH[@]}" bash -s -- "$HOST" "${PUBLIC_URL:-}" "$APP_PRIVATE_IP" "$OBS_PRIVATE_IP" <<'REMOTE'
set -euo pipefail
HOST="$1"
PUBLIC_URL="$2"
APP_PRIVATE_IP="$3"
OBS_PRIVATE_IP="$4"
cd ~/app
git fetch -q origin main && git reset -q --hard origin/main
if [ ! -f .env ]; then
  # Secrets are generated here and never leave the server.
  cp .env.example .env
  sed -i "s/^JWT_SECRET=.*/JWT_SECRET=$(openssl rand -hex 32)/; s/^INTERNAL_TOKEN=.*/INTERNAL_TOKEN=$(openssl rand -hex 32)/" .env
  echo "QUIET_REQUEST_LOGS=1" >> .env
fi
grep -q '^SITE_ADDRESS=' .env && sed -i "s/^SITE_ADDRESS=.*/SITE_ADDRESS=$HOST/" .env || echo "SITE_ADDRESS=$HOST" >> .env
grep -q '^EVAL_ENABLED=1' .env || echo "EVAL_ENABLED=1" >> .env
# Generated once on the server, never committed: the copilot's bearer token and Grafana's admin password.
grep -q '^OPS_TOKEN=[0-9a-f]\{48\}$' .env || { sed -i '/^OPS_TOKEN=/d' .env; echo "OPS_TOKEN=$(openssl rand -hex 24)" >> .env; }
grep -q '^GRAFANA_ADMIN_PASSWORD=[0-9a-f]\{24\}$' .env || { sed -i '/^GRAFANA_ADMIN_PASSWORD=/d' .env; echo "GRAFANA_ADMIN_PASSWORD=$(openssl rand -hex 12)" >> .env; }
PUBLIC="${PUBLIC_URL:-https://$HOST}"
sed -i '/^GRAFANA_ROOT_URL=/d' .env; echo "GRAFANA_ROOT_URL=${PUBLIC%/}/grafana/" >> .env
sed -i '/^APP_PRIVATE_IP=/d; /^OBS_PRIVATE_IP=/d' .env
COMPOSE="sudo docker compose -f docker-compose.yml -f docker-compose.prod.yml"
# The Caddyfile is a single-file mount; git replaces the file, so restart Caddy to read the new one.
# These read config files mounted from the repo; `up` does not recreate them when only
# those files change, and Grafana reads data sources only at start.
RESTART="caddy grafana prometheus loki vector"
if [ -n "$OBS_PRIVATE_IP" ]; then
  printf 'APP_PRIVATE_IP=%s\nOBS_PRIVATE_IP=%s\n' "$APP_PRIVATE_IP" "$OBS_PRIVATE_IP" >> .env
  # Stop this server's copies of what moved to the obs server.
  $COMPOSE --profile on-obs-server -f docker-compose.split-app.yml rm -sf payment-mock prometheus loki grafana
  COMPOSE="$COMPOSE -f docker-compose.split-app.yml"
  RESTART="caddy vector"
fi
$COMPOSE up -d --build --remove-orphans
$COMPOSE restart $RESTART
sudo docker image prune -f >/dev/null
REMOTE

if [ -n "${OBS_INSTANCE:-}" ]; then
  echo "== deploying the obs server ($OBS_PRIVATE_IP)"
  for _ in $(seq 1 60); do "${OBS_SSH[@]}" test -f .bootstrap-done 2>/dev/null && break; sleep 10; done
  # Same secrets as the app server (internal token, webhook secret, Grafana's): copied
  # server to server, never printed or stored here.
  "${SSH[@]}" cat app/.env | "${OBS_SSH[@]}" 'cat > /tmp/app.env'
  "${OBS_SSH[@]}" bash -s <<'REMOTE'
set -euo pipefail
cd ~/app
git fetch -q origin main && git reset -q --hard origin/main
install -m 600 /tmp/app.env .env && rm -f /tmp/app.env
COMPOSE="sudo docker compose -f docker-compose.yml -f docker-compose.prod.yml -f docker-compose.split-obs.yml"
$COMPOSE up -d --build payment-mock redis prometheus loki grafana vector
$COMPOSE restart prometheus loki grafana vector
sudo docker image prune -f >/dev/null
REMOTE
fi

echo "== waiting for https://$HOST to answer (first certificate can take a minute)"
for _ in $(seq 1 40); do
  curl -fsS "https://$HOST/healthz" >/dev/null 2>&1 && { echo "LIVE: https://$HOST"; exit 0; }
  sleep 5
done
echo "not answering yet over HTTPS; check: ssh ... 'cd app && sudo docker compose logs caddy gateway'" >&2
exit 1
