#!/usr/bin/env bash
# run from anywhere: can a stranger read transit.json, and will a browser on my site accept it (CORS)?
# usage: scripts/check_public.sh https://objectstorage.<region>.oraclecloud.com/n/<namespace>/b/transit-public/o/transit.json
set -u
URL="$1"

echo "== reading it without a key"
curl -s "$URL" | head -c 200; echo

echo "== headers"
curl -sI -H "Origin: https://chaimagharbi.com" "$URL" | grep -iE "^HTTP|content-type|cache-control|access-control"

# no access-control-allow-origin line = the browser refuses it, the page says "data unavailable"
curl -sI -H "Origin: https://chaimagharbi.com" "$URL" | grep -qi "access-control-allow-origin" \
    && echo "== CORS ok" || echo "== CORS missing: fall back to option A (ADR-0010)"
