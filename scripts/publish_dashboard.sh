#!/usr/bin/env bash
# nightly (04:00 UTC, after silver of yesterday is done): build transit.json, then upload it to the bucket
# upload only if the build worked, a failed night keeps yesterday's file online (ADR-0010)
set -u
cd /home/ubuntu/paris-transit-reliability

# read only the 2 lines I need from .env, never `source` it: bash would run every line as a command
env_get() { grep -E "^$1 *=" .env | tail -1 | cut -d= -f2- | tr -d ' "'"'"; }

OCI=~/oci-venv/bin/oci
FILE="$(env_get PUBLISH_FILE)"; FILE="${FILE:-/home/ubuntu/data/publish/transit.json}"
BUCKET="$(env_get DASHBOARD_BUCKET)"; BUCKET="${BUCKET:-transit-public}"

.venv/bin/python dashboard.py || { echo "$(date -u +%FT%TZ) publish status=skipped dashboard.py failed"; exit 1; }

# first run ever: dashboard.py skipped (less than 7 silver days), nothing to upload yet
[ -f "$FILE" ] || { echo "$(date -u +%FT%TZ) publish status=skipped no $FILE"; exit 1; }

$OCI os object put --bucket-name "$BUCKET" --file "$FILE" --name transit.json \
    --content-type application/json --cache-control "max-age=300" --force > /dev/null \
    && echo "$(date -u +%FT%TZ) publish status=ok bucket=$BUCKET size=$(stat -c %s "$FILE")" \
    || { echo "$(date -u +%FT%TZ) publish status=failed upload"; exit 1; }
