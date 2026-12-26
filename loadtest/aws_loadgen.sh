#!/usr/bin/env bash
# Distributed load test from AWS: several load machines in the server's region, each
# running several Locust processes on its own slice of buyers, all on one seeded item.
#
#   bash loadtest/aws_loadgen.sh up 3                     # start 3 load machines (c7i-flex.large)
#   HOST=https://<app> USERS=1800 STOCK=500 DURATION=3m bash loadtest/aws_loadgen.sh run
#   bash loadtest/aws_loadgen.sh down                     # terminate them
#
# Needs uv, the AWS CLI (profile and region below) and SSH through the EC2 Instance
# Connect Endpoint (SSH_PROXY_SCRIPT). Results land in loadtest/results/<run>/.
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1 AWS_PROFILE="${AWS_PROFILE:-blinkut}" AWS_DEFAULT_REGION="${AWS_REGION:-ap-southeast-2}"

STATE=loadtest/.loadgens
TYPE="${TYPE:-c7i-flex.large}"
KEY="${KEY:-$HOME/.ssh/blinkut-aws.pem}"
SSH_PROXY_SCRIPT="${SSH_PROXY_SCRIPT:-$HOME/.ssh/blinkut-eice-proxy.sh}"
PROCS="${PROCS:-2}"   # Locust processes per machine (one per vCPU)

server() { aws ec2 describe-instances --filters Name=tag:Name,Values=blinkut Name=instance-state-name,Values=running \
             --query "Reservations[0].Instances[0].$1" --output text; }
# By name, not the server's first group: the server is also in "blinkut-internal", which
# opens Postgres and Redis to its members. Load machines get only the web group (SSH from
# the Instance Connect endpoint, nothing private).
web_group() { aws ec2 describe-security-groups --filters Name=group-name,Values=blinkut-sg Name=vpc-id,Values="$(server VpcId)" \
                --query 'SecurityGroups[0].GroupId' --output text; }
ssh_to() { local id=$1; shift
  ssh -i "$KEY" -o "ProxyCommand=bash $SSH_PROXY_SCRIPT $id" -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null \
      -o LogLevel=ERROR -o ConnectTimeout=30 -o ServerAliveInterval=15 "ubuntu@$id" "$@"; }
scp_to() { local id=$1 src=$2 dst=$3
  scp -q -i "$KEY" -o "ProxyCommand=bash $SSH_PROXY_SCRIPT $id" -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null \
      -o LogLevel=ERROR "$src" "ubuntu@$id:$dst"; }
scp_from() { local id=$1 src=$2 dst=$3
  scp -q -i "$KEY" -o "ProxyCommand=bash $SSH_PROXY_SCRIPT $id" -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null \
      -o LogLevel=ERROR "ubuntu@$id:$src" "$dst"; }

up() {
  local n=${1:-3}
  local userdata='#!/bin/bash
curl -LsSf https://astral.sh/uv/install.sh | env UV_INSTALL_DIR=/usr/local/bin sh
uv venv /opt/locust && uv pip install --python /opt/locust/bin/python locust requests
sysctl -w net.ipv4.ip_local_port_range="1024 65000" net.ipv4.tcp_tw_reuse=1 fs.file-max=1000000
echo "* soft nofile 200000" >> /etc/security/limits.conf; echo "* hard nofile 200000" >> /etc/security/limits.conf
touch /var/lib/loadgen-ready'
  aws ec2 run-instances --count "$n" --instance-type "$TYPE" --image-id "$(server ImageId)" \
    --key-name "$(server KeyName)" --subnet-id "$(server SubnetId)" \
    --security-group-ids "$(web_group)" \
    --user-data "$userdata" \
    --tag-specifications 'ResourceType=instance,Tags=[{Key=Name,Value=blinkut-loadgen}]' \
    --query 'Instances[].InstanceId' --output text | tr '\t' '\n' > "$STATE"
  echo "started: $(tr '\n' ' ' < "$STATE")"
  aws ec2 wait instance-running --instance-ids $(cat "$STATE")
  for id in $(cat "$STATE"); do
    for _ in $(seq 1 60); do ssh_to "$id" "test -f /var/lib/loadgen-ready" </dev/null 2>/dev/null && break; sleep 10; done
    echo "ready: $id"
  done
}

run() {
  : "${HOST:?set HOST}"
  local users=${USERS:-1800} stock=${STOCK:-500} duration=${DURATION:-3m} spawn=${SPAWN_RATE:-600}
  local ids=($(cat "$STATE")) out="loadtest/results/$(date +%Y%m%d-%H%M%S)"
  local workers=$(( ${#ids[@]} * PROCS )) per=$(( users / (${#ids[@]} * PROCS) ))
  mkdir -p "$out"
  if [ -n "${SEED_FILE:-}" ]; then  # reuse an earlier run's items and buyers
    cp "$SEED_FILE" "$out/seed.json"
  elif [ "${SCENARIO:-hot}" = wide ]; then  # the brief's sale: STORES x PRODUCTS items, STOCK units each
    uv run python loadtest/seed_catalog.py --host "$HOST" --stores "${STORES:-500}" --products "${PRODUCTS:-20}" \
      --stock "$stock" --users "$users" --prefix "w$(date +%H%M)" --out "$out/seed.json"
  else  # one hot item
    echo "seeding $stock units and $users buyers on $HOST"
    curl -fsS -X POST "$HOST/api/eval/setup" -H 'content-type: application/json' --max-time 300 \
      -d "{\"store_id\":\"store_1\",\"product_id\":\"flash_$(date +%H%M%S)\",\"stock\":$stock,\"users\":$users}" > "$out/seed.json"
  fi
  uv run python -c "import json,sys; d=json.load(open(sys.argv[1])); print('item', d['store_id'], d['product_id'], len(d['users']), 'buyers')" "$out/seed.json"

  for id in "${ids[@]}"; do
    { scp_to "$id" loadtest/locustfile.py locustfile.py && scp_to "$id" "$out/seed.json" seed.json; } </dev/null &
  done; wait

  echo "running $workers Locust processes x $per buyers for $duration (spawn $spawn/s overall)"
  local w=0
  for id in "${ids[@]}"; do
    local cmds=""
    for p in $(seq 0 $((PROCS - 1))); do
      cmds+="TOKENS_FILE=seed.json TOKEN_OFFSET=$((w * per)) TOKEN_COUNT=$per STOCK=$stock NEAREST=${NEAREST:-} RESULT_FILE=result_$w.json "
      cmds+="nohup /opt/locust/bin/locust -f locustfile.py ${USER_CLASS:-Buyer} --headless -u $per -r $(( spawn / workers + 1 )) -t $duration "
      cmds+="--host $HOST --only-summary --stop-timeout 10 > run_$w.log 2>&1 & "
      w=$((w + 1))
    done
    ssh_to "$id" "ulimit -n 200000; rm -f result_*.json run_*.log; $cmds wait" </dev/null &
  done
  wait

  for id in "${ids[@]}"; do scp_from "$id" "result_*.json" "$out/" </dev/null & done; wait
  for id in "${ids[@]}"; do scp_from "$id" "run_*.log" "$out/" </dev/null & done; wait
  echo "== combined ($out)"
  uv run python loadtest/merge_results.py "$out"/result_*.json | tee "$out/summary.txt"
  uv run python -c "import json,sys; d=json.load(open(sys.argv[1])); print('verify:', 'psql -v store=%s -v product=%s -f loadtest/verify_oversell.sql' % (d['store_id'], d['product_id']))" "$out/seed.json"
}

down() {
  [ -s "$STATE" ] || { echo "no load machines recorded"; return; }
  aws ec2 terminate-instances --instance-ids $(cat "$STATE") --query 'TerminatingInstances[].[InstanceId,CurrentState.Name]' --output text
  rm -f "$STATE"
}

"${1:?up|run|down}" "${@:2}"
