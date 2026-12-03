#!/usr/bin/env bash
# Create the cloud GPU machine and copy the repo onto it. BILLABLE (~$0.70/h in eu-central-1).
#
# Creates, all tagged Project=rkp-gpu:
#   - key pair rkp-gpu (private key saved to $KEY_FILE)
#   - security group rkp-gpu in the default VPC: SSH from this machine's public IP only
#   - one g4dn.xlarge instance, root volume deleted on termination, IMDSv2 only,
#     powered off (= terminated) by itself after MAX_HOURS
# Teardown: scripts/cloud/down.sh (deletes all of the above and checks nothing is left).
#
# Usage: CONFIRM=yes scripts/cloud/up.sh
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
repo="$(cd "$here/../.." && pwd)"
# shellcheck source=cloud.env
source "$here/cloud.env"

if [[ "${CONFIRM:-}" != yes ]]; then
    echo "This creates billable AWS resources ($INSTANCE_TYPE in $REGION). Re-run with CONFIRM=yes." >&2
    exit 1
fi
aws() { command aws --region "$REGION" "$@"; }
trap 'echo "up.sh failed: run scripts/cloud/down.sh to remove anything it created." >&2' ERR

tags() { echo "ResourceType=$1,Tags=[{Key=Project,Value=$NAME},{Key=Name,Value=$NAME}]"; }

live=$(aws ec2 describe-instances \
    --filters "Name=tag:Project,Values=$NAME" "Name=instance-state-name,Values=pending,running,stopping,stopped" \
    --query 'Reservations[].Instances[].InstanceId' --output text)
if [[ -n "$live" ]]; then
    echo "an rkp-gpu instance already exists: $live (use ssh.sh, or down.sh first)" >&2
    exit 1
fi
if [[ -n "$(git -C "$repo" status --porcelain)" ]]; then
    echo "warning: uncommitted changes are NOT copied (git archive HEAD)" >&2
fi

echo "== key pair"
if [[ -e "$KEY_FILE" ]]; then
    echo "$KEY_FILE already exists; remove it (or run down.sh) first" >&2
    exit 1
fi
mkdir -p "$(dirname "$KEY_FILE")"
(umask 077 && aws ec2 create-key-pair --key-name "$NAME" --key-type ed25519 \
    --tag-specifications "$(tags key-pair)" --query KeyMaterial --output text >"$KEY_FILE")

echo "== security group (SSH from this IP only)"
my_ip=$(curl -fsS https://checkip.amazonaws.com)
vpc=$(aws ec2 describe-vpcs --filters Name=is-default,Values=true --query 'Vpcs[0].VpcId' --output text)
sg=$(aws ec2 create-security-group --group-name "$NAME" --vpc-id "$vpc" \
    --description "rkp cloud GPU run: SSH from the owner IP only" \
    --tag-specifications "$(tags security-group)" --query GroupId --output text)
aws ec2 authorize-security-group-ingress --group-id "$sg" --protocol tcp --port 22 \
    --cidr "$my_ip/32" >/dev/null

echo "== instance"
# Try each default subnet (one per AZ) in turn: a single AZ can be out of GPU capacity.
user_data=$(printf '#!/bin/bash\nshutdown -h +%d\n' $((MAX_HOURS * 60)))
id=""
for subnet in $(aws ec2 describe-subnets --filters "Name=vpc-id,Values=$vpc" Name=default-for-az,Values=true \
    --query 'Subnets[].SubnetId' --output text); do
    if id=$(aws ec2 run-instances --image-id "$AMI_ID" --instance-type "$INSTANCE_TYPE" \
        --key-name "$NAME" --security-group-ids "$sg" --subnet-id "$subnet" \
        --block-device-mappings "DeviceName=/dev/sda1,Ebs={VolumeSize=$DISK_GB,VolumeType=gp3,DeleteOnTermination=true}" \
        --metadata-options HttpTokens=required \
        --instance-initiated-shutdown-behavior terminate \
        --user-data "$user_data" \
        --tag-specifications "$(tags instance)" "$(tags volume)" \
        --query 'Instances[0].InstanceId' --output text 2>"$here/.run-instances.err"); then
        break
    fi
    echo "  $subnet: $(tr '\n' ' ' <"$here/.run-instances.err")"
    id=""
done
rm -f "$here/.run-instances.err"
[[ -n "$id" ]] || { echo "no subnet had capacity" >&2; false; }
echo "  $id: waiting for status checks (~3 min)"
aws ec2 wait instance-status-ok --instance-ids "$id"
ip=$(aws ec2 describe-instances --instance-ids "$id" \
    --query 'Reservations[0].Instances[0].PublicIpAddress' --output text)

echo "== copy repo (git HEAD) to $ip"
ssh_opts=(-i "$KEY_FILE" -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10)
until ssh "${ssh_opts[@]}" "$SSH_USER@$ip" true 2>/dev/null; do sleep 5; done
git -C "$repo" archive --format=tar HEAD | ssh "${ssh_opts[@]}" "$SSH_USER@$ip" \
    'mkdir -p ray_k8s && tar -x -C ray_k8s'

cat <<EOF

Up: $id at $ip. It terminates itself in $MAX_HOURS h at the latest.
Next:   scripts/cloud/ssh.sh 'cd ray_k8s && scripts/cloud/bootstrap.sh'
Then:   docs/demos/cloud-gpu.md
Always: scripts/cloud/down.sh
EOF
