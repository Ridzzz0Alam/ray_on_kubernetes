#!/usr/bin/env bash
# SSH into the rkp-gpu instance (found by tag). Extra args are the remote command.
#   scripts/cloud/ssh.sh                          interactive shell
#   scripts/cloud/ssh.sh 'cd ray_k8s && make test'
#   scripts/cloud/ssh.sh -L 8000:127.0.0.1:8000   tunnel the API to this laptop
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=cloud.env
source "$here/cloud.env"

ip=$(aws --region "$REGION" ec2 describe-instances \
    --filters "Name=tag:Project,Values=$NAME" Name=instance-state-name,Values=running \
    --query 'Reservations[0].Instances[0].PublicIpAddress' --output text)
if [[ -z "$ip" || "$ip" == None ]]; then
    echo "no running rkp-gpu instance" >&2
    exit 1
fi
exec ssh -t -i "$KEY_FILE" -o StrictHostKeyChecking=accept-new "$SSH_USER@$ip" "$@"
