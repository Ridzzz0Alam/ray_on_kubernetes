#!/usr/bin/env bash
# Read-only, free: how likely each AZ is to have capacity for each INSTANCE_TYPES entry, as EC2's
# Spot placement score (1 = very unlikely, 10 = very likely). Spot and on-demand draw on the same
# pools, so it's a decent go/no-go signal before up.sh. Creates nothing.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=cloud.env
source "$here/cloud.env"

echo "$(date '+%a %H:%M %Z')  $REGION  (score 1-10 per AZ; >= 5 is worth launching)"
for type in $INSTANCE_TYPES g5.xlarge; do
    scores=$(aws --region "$REGION" ec2 get-spot-placement-scores --instance-types "$type" \
        --target-capacity 1 --single-availability-zone --region-names "$REGION" \
        --query 'SpotPlacementScores[].[AvailabilityZoneId,Score]' --output text | sort | tr '\t\n' '= ')
    printf '  %-12s %s\n' "$type" "$scores"
done
