#!/usr/bin/env bash
# Cutover step 1 of 3 — stop the API and the worker in London so nothing new is written to the old database.
# The website keeps answering from London until DNS moves. To undo:  ROLLBACK=1 bash cutover-1-stop-london.sh
set -euo pipefail
LONDON="${LONDON:-root@178.62.81.206}"

if [[ "${ROLLBACK:-0}" == "1" ]]; then
  echo "[london] starting the API and worker again"
  ssh "$LONDON" 'pm2 start churpay-api churpay-workers >/dev/null 2>&1 || pm2 resurrect; pm2 save >/dev/null; sleep 5; curl -s -m 10 http://127.0.0.1:8080/health; echo'
  exit 0
fi

echo "[london] stopping churpay-api and churpay-workers at $(date +%H:%M:%S)"
ssh "$LONDON" 'pm2 stop churpay-api churpay-workers >/dev/null 2>&1 || true; pm2 save >/dev/null; pm2 jlist | python3 -c "import sys,json;[print(\" \",p[\"name\"],p[\"pm2_env\"][\"status\"]) for p in json.load(sys.stdin)]"'
code="$(curl -s -m 10 -o /dev/null -w '%{http_code}' https://api.churpay.com/health || true)"
echo "[london] public health now answers $code (502 or 000 is what we want)"
echo "[london] next:  bash churpay-api/scripts/gcp-copy-db-to-jnb.sh"
