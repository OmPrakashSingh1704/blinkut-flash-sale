#!/usr/bin/env bash
# Creates (or finds) the second server: the payment provider stand-in and the metrics and
# log stores (docker-compose.split-obs.yml). Safe to re-run. Prints its instance id.
#   bash deploy/aws_provision_obs.sh
# Needs the app server from aws_provision.sh. Both servers join "blinkut-internal", which
# lets them reach each other and nothing else. The second server takes no traffic from the
# internet: SSH only through the EC2 Instance Connect endpoint, like the app server.
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."

AWS="${AWS:-aws}"
export AWS_DEFAULT_REGION="${AWS_REGION:-ap-southeast-2}"
TYPE="${INSTANCE_TYPE:-t3.small}"
TAG='Key=Project,Value=blinkut-obs'
say() { echo "== $*" >&2; }

APP=$($AWS ec2 describe-instances --filters Name=tag:Project,Values=blinkut Name=instance-state-name,Values=running \
       --query 'Reservations[0].Instances[0].InstanceId' --output text)
[ "$APP" != "None" ] || { echo "no running app server (run deploy/aws_provision.sh first)" >&2; exit 1; }
read -r SUBNET VPC <<<"$($AWS ec2 describe-instances --instance-ids "$APP" \
  --query 'Reservations[0].Instances[0].[SubnetId,VpcId]' --output text)"

group() {  # name description -> id, created if missing
  local id
  id=$($AWS ec2 describe-security-groups --filters Name=group-name,Values="$1" Name=vpc-id,Values="$VPC" \
        --query 'SecurityGroups[0].GroupId' --output text)
  if [ "$id" = "None" ]; then
    id=$($AWS ec2 create-security-group --group-name "$1" --description "$2" --vpc-id "$VPC" \
          --tag-specifications "ResourceType=security-group,Tags=[{$TAG}]" --query GroupId --output text)
    say "created security group $1 ($id)"
  fi
  echo "$id"
}
INTERNAL=$(group blinkut-internal "blinkut app and obs servers reach each other")
$AWS ec2 authorize-security-group-ingress --group-id "$INTERNAL" --protocol tcp --port 0-65535 \
  --source-group "$INTERNAL" >/dev/null 2>&1 || true
OBS_SG=$(group blinkut-obs-sg "blinkut obs server: ssh through the instance connect endpoint only")
EICE_SG=$($AWS ec2 describe-security-groups --filters Name=group-name,Values=blinkut-eice-sg Name=vpc-id,Values="$VPC" \
           --query 'SecurityGroups[0].GroupId' --output text)
$AWS ec2 authorize-security-group-ingress --group-id "$OBS_SG" --protocol tcp --port 22 \
  --source-group "$EICE_SG" >/dev/null 2>&1 || true

# The app server joins the internal group too, keeping the groups it has.
APP_SGS=$($AWS ec2 describe-instances --instance-ids "$APP" --query 'Reservations[0].Instances[0].SecurityGroups[].GroupId' --output text)
if ! grep -qw "$INTERNAL" <<<"$APP_SGS"; then
  $AWS ec2 modify-instance-attribute --instance-id "$APP" --groups $APP_SGS "$INTERNAL"
  say "app server $APP joined blinkut-internal"
fi

OBS=$($AWS ec2 describe-instances --filters Name=tag:Project,Values=blinkut-obs \
       Name=instance-state-name,Values=pending,running,stopping,stopped \
       --query 'Reservations[0].Instances[0].InstanceId' --output text)
if [ "$OBS" = "None" ]; then
  AMI=$($AWS ec2 describe-instances --instance-ids "$APP" --query 'Reservations[0].Instances[0].ImageId' --output text)
  # The same instance role as the app server: Grafana reads CloudFront's numbers from CloudWatch.
  OBS=$($AWS ec2 run-instances --image-id "$AMI" --instance-type "$TYPE" --key-name blinkut-key \
      --subnet-id "$SUBNET" --security-group-ids "$OBS_SG" "$INTERNAL" --user-data file://deploy/bootstrap.sh \
      --iam-instance-profile Name=blinkut-server \
      --block-device-mappings 'DeviceName=/dev/sda1,Ebs={VolumeSize=20,VolumeType=gp3,DeleteOnTermination=true}' \
      --metadata-options HttpTokens=required,HttpPutResponseHopLimit=2 \
      --tag-specifications "ResourceType=instance,Tags=[{$TAG},{Key=Name,Value=blinkut-obs}]" \
                           "ResourceType=volume,Tags=[{$TAG}]" \
      --query 'Instances[0].InstanceId' --output text)
  say "launched $OBS ($TYPE) in $SUBNET"
fi
$AWS ec2 start-instances --instance-ids "$OBS" >/dev/null 2>&1 || true
$AWS ec2 wait instance-running --instance-ids "$OBS"
say "obs server $OBS at $($AWS ec2 describe-instances --instance-ids "$OBS" --query 'Reservations[0].Instances[0].PrivateIpAddress' --output text)"
echo "$OBS"
