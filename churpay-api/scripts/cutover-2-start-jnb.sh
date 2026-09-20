#!/usr/bin/env bash
# Cutover step 2 of 3 — after the final database copy, switch Johannesburg from the rehearsal settings
# (worker and every outbound job off) to the real production settings and start both pm2 apps.
set -euo pipefail
JNB="${JNB:-churpay-jnb}"

ssh "$JNB" bash -s <<'EOF'
set -e
cd /etc/churpay
[ -f churpay-api.env.cutover ] || { echo "missing /etc/churpay/churpay-api.env.cutover" >&2; exit 1; }
cp churpay-api.env "churpay-api.env.rehearsal-$(date +%Y%m%d%H%M)"
cp churpay-api.env.cutover churpay-api.env
chmod 600 churpay-api.env
echo "[jnb] production settings in place: worker=$(sed -n 's/^PM2_WORKER_ENABLED=//p' churpay-api.env) jobs=$(sed -n 's/^NOTIFICATION_JOBS_ENABLED=//p' churpay-api.env)"
cd /var/www/churpay/repo/churpay-api
pm2 delete churpay-api churpay-workers >/dev/null 2>&1 || true
pm2 start deploy/ecosystem.config.cjs >/dev/null
pm2 save >/dev/null
sleep 10
pm2 jlist | python3 -c "import sys,json;[print(' ',p['name'],p['pm2_env']['status'],'restarts',p['pm2_env']['restart_time']) for p in json.load(sys.stdin)]"
echo -n "[jnb] health: "; curl -s -m 10 http://127.0.0.1:8080/health; echo
EOF
echo "[jnb] next: point api.churpay.com and churpay.com at 34.35.48.102, then  bash churpay-api/scripts/cutover-3-tls-jnb.sh"
