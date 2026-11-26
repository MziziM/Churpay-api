#!/bin/bash
# Lists past CRM calls saved as "answered" whose note says nobody picked up. Add --apply to correct them
# (the call becomes "no answer" and its notification's last word changes). Nothing else is touched.
set -euo pipefail
ssh -o ConnectTimeout=15 churpay-jnb "cd /var/www/churpay/repo/churpay-api && node --env-file=/etc/churpay/churpay-api.env scripts/ops/crm-fix-no-answer-calls.mjs ${1:-}" 2>&1 | grep -v "^DB SSL\|^  [a-zA-Z]*:\|^}$"
