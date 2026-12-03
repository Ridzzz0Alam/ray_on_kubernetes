#!/usr/bin/env bash
# Delete everything up.sh creates, then check that nothing tagged Project=rkp-gpu is left.
# Safe to run any number of times, and after a half-finished up.sh.
# Exit 0 only when the account is clean.
set -uo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=cloud.env
source "$here/cloud.env"
aws() { command aws --region "$REGION" "$@"; }

instances() {
    aws ec2 describe-instances \
        --filters "Name=tag:Project,Values=$NAME" \
        "Name=instance-state-name,Values=pending,running,stopping,stopped,shutting-down" \
        --query 'Reservations[].Instances[].InstanceId' --output text
}
security_group() {
    aws ec2 describe-security-groups --filters "Name=group-name,Values=$NAME" \
        --query 'SecurityGroups[].GroupId' --output text
}
volumes() {
    aws ec2 describe-volumes --filters "Name=tag:Project,Values=$NAME" \
        --query 'Volumes[].VolumeId' --output text
}
key_pair() {
    aws ec2 describe-key-pairs --filters "Name=key-name,Values=$NAME" \
        --query 'KeyPairs[].KeyPairId' --output text
}

ids=$(instances)
if [[ -n "$ids" ]]; then
    echo "== terminating $ids"
    # shellcheck disable=SC2086  # one word per id
    aws ec2 terminate-instances --instance-ids $ids >/dev/null
    # shellcheck disable=SC2086
    aws ec2 wait instance-terminated --instance-ids $ids
fi
sg=$(security_group)
if [[ -n "$sg" ]]; then
    echo "== deleting security group $sg"
    aws ec2 delete-security-group --group-id "$sg"
fi
vols=$(volumes)
if [[ -n "$vols" ]]; then
    echo "== waiting for root volumes $vols to be deleted (DeleteOnTermination)"
    # shellcheck disable=SC2086
    aws ec2 wait volume-deleted --volume-ids $vols 2>/dev/null || true
fi
if [[ -n "$(key_pair)" ]]; then
    echo "== deleting key pair $NAME"
    aws ec2 delete-key-pair --key-name "$NAME" >/dev/null
fi
rm -f "$KEY_FILE"

echo "== check: nothing tagged $NAME left in $REGION"
left=0
for what in instances security_group volumes key_pair; do
    found=$($what)
    printf '  %-15s %s\n' "$what" "${found:-none}"
    [[ -z "$found" ]] || left=1
done
if ((left)); then
    echo "NOT CLEAN: check the console" >&2
    exit 1
fi
echo "clean"
