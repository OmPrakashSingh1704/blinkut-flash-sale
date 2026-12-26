#!/usr/bin/env bash
# Deploys the latest main to the server and waits until it answers over HTTPS.
#   bash deploy/aws_deploy.sh <public-ip>
set -euo pipefail
IP="${1:?usage: aws_deploy.sh <public-ip>}"
KEY_FILE="${KEY_FILE:-$HOME/.ssh/blinkut-aws.pem}"
HOST="${IP//./-}.sslip.io"
SSH=(ssh -i "$KEY_FILE" -o StrictHostKeyChecking=accept-new -o ConnectTimeout=20 ${SSH_PROXY:+-o "ProxyCommand=$SSH_PROXY"} "ubuntu@$IP")

echo "== waiting for first-boot setup (Docker install) to finish"
for _ in $(seq 1 60); do
  "${SSH[@]}" test -f .bootstrap-done 2>/dev/null && break
  sleep 10
done
"${SSH[@]}" test -f .bootstrap-done || { echo "bootstrap never finished; check /var/log/cloud-init-output.log" >&2; exit 1; }

echo "== deploying to https://$HOST"
"${SSH[@]}" bash -s -- "$HOST" "${PUBLIC_URL:-}" "${CDN_DISTRIBUTION_ID:-}" <<'REMOTE'
set -euo pipefail
HOST="$1"
PUBLIC_URL="$2"
CDN_DISTRIBUTION_ID="$3"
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
if [ -n "$CDN_DISTRIBUTION_ID" ]; then sed -i '/^CDN_DISTRIBUTION_ID=/d' .env; echo "CDN_DISTRIBUTION_ID=$CDN_DISTRIBUTION_ID" >> .env; fi
sudo docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d --build --remove-orphans
# The Caddyfile is a single-file mount; git replaces the file, so restart Caddy to read the new one.
sudo docker compose -f docker-compose.yml -f docker-compose.prod.yml restart caddy
sudo docker image prune -f >/dev/null
REMOTE

echo "== waiting for https://$HOST to answer (first certificate can take a minute)"
for _ in $(seq 1 40); do
  curl -fsS "https://$HOST/healthz" >/dev/null 2>&1 && { echo "LIVE: https://$HOST"; exit 0; }
  sleep 5
done
echo "not answering yet over HTTPS; check: ssh ... 'cd app && sudo docker compose logs caddy gateway'" >&2
exit 1
