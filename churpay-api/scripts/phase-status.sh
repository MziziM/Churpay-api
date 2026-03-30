#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
APP_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

SERVER_HOST="${SERVER_HOST:-root@178.62.81.206}"
REMOTE_DIR="${REMOTE_DIR:-/var/www/churpay/repo/churpay-api}"
API_BASE_URL="${API_BASE_URL:-https://api.churpay.com}"
PROVIDER="${PROVIDER:-payfast}"
CHURPAY_ENV_FILE="${CHURPAY_ENV_FILE:-/etc/churpay/churpay-api.env}"

SSH_OPTS=(
  -o ServerAliveInterval=20
  -o ServerAliveCountMax=6
)

usage() {
  cat <<'EOF'
Usage:
  bash scripts/phase-status.sh
  bash scripts/phase-status.sh --server
  bash scripts/phase-status.sh --remote

Behavior:
  - auto mode: runs local server checks if /etc/churpay/churpay-api.env exists, otherwise runs remote over SSH
  - --server: force local/server checks
  - --remote: force remote checks over SSH

Environment overrides:
  SERVER_HOST, REMOTE_DIR, API_BASE_URL, PROVIDER, CHURPAY_ENV_FILE
EOF
}

need_cmd() {
  command -v "$1" >/dev/null 2>&1 || {
    echo "[phase-status] missing required command: $1" >&2
    exit 1
  }
}

section() {
  echo
  echo "== $1 =="
}

run_server_checks() {
  need_cmd npm
  need_cmd curl
  need_cmd jq
  need_cmd pm2

  cd "${APP_DIR}"

  local database_url="${DATABASE_URL:-}"
  if [[ -z "${database_url}" && -f "${CHURPAY_ENV_FILE}" ]]; then
    database_url="$(sed -n 's/^DATABASE_URL=//p' "${CHURPAY_ENV_FILE}" | head -n1)"
  fi

  section "Context"
  echo "utc_now=$(date -u +"%Y-%m-%dT%H:%M:%SZ")"
  echo "app_dir=${APP_DIR}"
  echo "api_base_url=${API_BASE_URL}"
  echo "provider=${PROVIDER}"
  echo "env_file=${CHURPAY_ENV_FILE}"

  section "Drift"
  npm run -s migrate:drift

  section "Health"
  curl -fsS "${API_BASE_URL}/health" | jq .

  section "PM2"
  pm2 status

  section "Webhook Inbox Summary"
  node scripts/webhook-inbox-ops.mjs summary --provider "${PROVIDER}"

  if command -v psql >/dev/null 2>&1 && [[ -n "${database_url}" ]]; then
    section "DB Reliability Snapshot"
    psql "${database_url}" -P pager=off -c \
      "select status,count(*) from webhook_inbox group by status order by status;" || true
    psql "${database_url}" -P pager=off -c \
      "select count(*) as payment_events_total from payment_events;" || true
    psql "${database_url}" -P pager=off -c \
      "select provider,type,status,intent_id,created_at from payment_events order by created_at desc limit 10;" || true
    psql "${database_url}" -P pager=off -c \
      "select run_date,campaign_key,status,audience_count,sent_count,failed_count,created_at from church_growth_auto_campaign_runs order by created_at desc limit 10;" || true
  else
    section "DB Reliability Snapshot"
    echo "[phase-status] skipped (psql missing or DATABASE_URL unavailable)"
  fi

  section "Done"
  echo "[phase-status] completed"
}

run_remote_checks() {
  need_cmd ssh

  ssh "${SSH_OPTS[@]}" "${SERVER_HOST}" \
    "REMOTE_DIR='${REMOTE_DIR}' API_BASE_URL='${API_BASE_URL}' PROVIDER='${PROVIDER}' CHURPAY_ENV_FILE='${CHURPAY_ENV_FILE}' bash -s" <<'EOF'
set -euo pipefail
cd "${REMOTE_DIR}"
if [[ -f "scripts/phase-status.sh" ]]; then
  bash scripts/phase-status.sh --server
  exit 0
fi

echo "== Context =="
echo "utc_now=$(date -u +"%Y-%m-%dT%H:%M:%SZ")"
echo "remote_dir=${REMOTE_DIR}"
echo "api_base_url=${API_BASE_URL}"
echo "provider=${PROVIDER}"
echo "env_file=${CHURPAY_ENV_FILE}"

echo
echo "== Drift =="
npm run -s migrate:drift

echo
echo "== Health =="
curl -fsS "${API_BASE_URL}/health" | jq .

echo
echo "== PM2 =="
pm2 status
EOF
}

MODE="${1:-auto}"
case "${MODE}" in
  -h|--help|help)
    usage
    exit 0
    ;;
  --server)
    run_server_checks
    exit 0
    ;;
  --remote)
    run_remote_checks
    exit 0
    ;;
  auto|"")
    ;;
  *)
    echo "[phase-status] unknown option: ${MODE}" >&2
    usage
    exit 1
    ;;
esac

if [[ -f "${CHURPAY_ENV_FILE}" ]] && command -v pm2 >/dev/null 2>&1; then
  run_server_checks
else
  run_remote_checks
fi
