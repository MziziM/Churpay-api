#!/bin/bash
# Shows the What's new notes written for 16, 17, 18, 20, 21 and 23 November. Add --apply to add them as DRAFTS in the owner
# portal › Churches › What's new. Nothing is shown to churches until you publish each one there. A note that is
# already there is skipped, so running this twice is safe.
set -euo pipefail
for day in 2026-11-16 2026-11-17 2026-11-18 2026-11-20 2026-11-21 2026-11-23 2026-11-24; do
  echo "== $day"
  ssh -o ConnectTimeout=15 churpay-jnb "cd /var/www/churpay/repo/churpay-api && node --env-file=/etc/churpay/churpay-api.env scripts/ops/whats-new-drafts.mjs $day ${1:-}" 2>&1 | grep -v "^DB SSL\|^  [a-zA-Z]*:\|^{\|^}" || true
done
