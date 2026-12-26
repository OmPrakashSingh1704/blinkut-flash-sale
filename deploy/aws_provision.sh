#!/usr/bin/env bash
# Creates (or finds) the AWS resources for the live deployment. Safe to re-run:
# everything is tagged Project=blinkut and reused if it already exists.
#   bash deploy/aws_provision.sh
set -euo pipefail
export MSYS_NO_PATHCONV=1  # Git Bash on Windows would otherwise rewrite /dev/sda1 into a Windows path
cd "$(dirname "$0")/.."

AWS="${AWS:-aws}"
export AWS_DEFAULT_REGION="${AWS_REGION:-ap-southeast-2}"  # the only region the account's organization allows
TYPE="${INSTANCE_TYPE:-t3.small}"
KEY_NAME=blinkut-key
KEY_FILE="$HOME/.ssh/blinkut-aws.pem"
SG_NAME=blinkut-sg
TAG='Key=Project,Value=blinkut'

say() { echo "== $*" >&2; }

say "account $($AWS sts get-caller-identity --query Account --output text), region $AWS_DEFAULT_REGION"

# SSH key pair: the private key is saved only on this machine.
if ! $AWS ec2 describe-key-pairs --key-names "$KEY_NAME" >/dev/null 2>&1; then
  mkdir -p "$HOME/.ssh"
  $AWS ec2 create-key-pair --key-name "$KEY_NAME" --key-type ed25519 \
    --tag-specifications "ResourceType=key-pair,Tags=[{$TAG}]" --query KeyMaterial --output text | tr -d '\r' > "$KEY_FILE"  # the Windows CLI writes CRLF, which ssh rejects
  chmod 400 "$KEY_FILE"
  say "created key pair, private key at $KEY_FILE"
else
  [ -f "$KEY_FILE" ] || { echo "key pair $KEY_NAME exists in AWS but $KEY_FILE is missing" >&2; exit 1; }
fi

# Firewall: web open to all, SSH only from this machine's current public IP.
VPC=$($AWS ec2 describe-vpcs --filters Name=is-default,Values=true --query 'Vpcs[0].VpcId' --output text)
SG=$($AWS ec2 describe-security-groups --filters Name=group-name,Values=$SG_NAME Name=vpc-id,Values=$VPC \
      --query 'SecurityGroups[0].GroupId' --output text)
if [ "$SG" = "None" ]; then
  SG=$($AWS ec2 create-security-group --group-name $SG_NAME --description "blinkut web and admin ssh" --vpc-id "$VPC" \
        --tag-specifications "ResourceType=security-group,Tags=[{$TAG}]" --query GroupId --output text)
  for port in 80 443; do
    $AWS ec2 authorize-security-group-ingress --group-id "$SG" --protocol tcp --port $port --cidr 0.0.0.0/0 >/dev/null
  done
  say "created security group $SG"
fi
MY_IP=$(curl -fsS https://checkip.amazonaws.com | tr -d '[:space:]')
$AWS ec2 authorize-security-group-ingress --group-id "$SG" --protocol tcp --port 22 --cidr "$MY_IP/32" >/dev/null 2>&1 \
  && say "allowed SSH from $MY_IP" || say "SSH from $MY_IP already allowed"

# Instance.
INSTANCE=$($AWS ec2 describe-instances --filters Name=tag:Project,Values=blinkut \
            Name=instance-state-name,Values=pending,running,stopping,stopped \
            --query 'Reservations[0].Instances[0].InstanceId' --output text)
if [ "$INSTANCE" = "None" ]; then
  # Latest Ubuntu 24.04 from Canonical's own AWS account (099720109477).
  AMI=$($AWS ec2 describe-images --owners 099720109477 \
        --filters 'Name=name,Values=ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-amd64-server-*' 'Name=state,Values=available' \
        --query 'sort_by(Images,&CreationDate)[-1].ImageId' --output text)
  INSTANCE=$($AWS ec2 run-instances --image-id "$AMI" --instance-type "$TYPE" --key-name $KEY_NAME \
      --security-group-ids "$SG" --user-data file://deploy/bootstrap.sh \
      --block-device-mappings 'DeviceName=/dev/sda1,Ebs={VolumeSize=30,VolumeType=gp3,DeleteOnTermination=true}' \
      --metadata-options HttpTokens=required \
      --tag-specifications "ResourceType=instance,Tags=[{$TAG},{Key=Name,Value=blinkut}]" \
                           "ResourceType=volume,Tags=[{$TAG}]" \
      --query 'Instances[0].InstanceId' --output text)
  say "launched $INSTANCE ($TYPE, Ubuntu 24.04)"
fi
$AWS ec2 start-instances --instance-ids "$INSTANCE" >/dev/null 2>&1 || true
$AWS ec2 wait instance-running --instance-ids "$INSTANCE"

# Fixed public address.
ALLOC=$($AWS ec2 describe-addresses --filters Name=tag:Project,Values=blinkut --query 'Addresses[0].AllocationId' --output text)
if [ "$ALLOC" = "None" ]; then
  ALLOC=$($AWS ec2 allocate-address --domain vpc --tag-specifications "ResourceType=elastic-ip,Tags=[{$TAG}]" \
          --query AllocationId --output text)
fi
$AWS ec2 associate-address --instance-id "$INSTANCE" --allocation-id "$ALLOC" >/dev/null
IP=$($AWS ec2 describe-addresses --allocation-ids "$ALLOC" --query 'Addresses[0].PublicIp' --output text)

say "instance $INSTANCE at $IP"
echo "$IP"
