#!/bin/bash
# Sends this morning's owner emails again in the wide layout. With no word after it, it only lists what would go.
#   --send              sends the owner's own emails (morning health, and the owner's sales digest)
#   --send --everyone   also sends each sales rep their digest again
set -euo pipefail
ssh -o ConnectTimeout=15 churpay-jnb "cd /var/www/churpay/repo/churpay-api && node --env-file=/etc/churpay/churpay-api.env scripts/ops/resend-morning-emails.mjs ${*:-}" 2>&1 | grep -v "^DB SSL\|^  [a-zA-Z]*:\|^}$"
