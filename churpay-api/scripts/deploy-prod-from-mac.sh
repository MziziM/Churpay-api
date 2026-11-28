#!/usr/bin/env bash
set -euo pipefail

# Canonical production deploy runner from macOS/dev machine.
# This script syncs the entire API repo subtree to the server, then performs:
# install -> migrate -> drift check -> pm2 restart -> health checks.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LOCAL_API_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

# Production moved from the London droplet (root@178.62.81.206) to Google Cloud Johannesburg on 2026-09-21.
# "churpay-jnb" is an ~/.ssh/config alias: mzizimzwakhe@34.35.48.102 with ~/.ssh/google_compute_engine.
SERVER_HOST="${SERVER_HOST:-churpay-jnb}"
REMOTE_DIR="${REMOTE_DIR:-/var/www/churpay/repo/churpay-api}"
APP_CFG="${APP_CFG:-/var/www/churpay/repo/churpay-api/deploy/ecosystem.config.cjs}"
APP_NAME="${APP_NAME:-churpay-api}"
WORKER_APP_NAME="${WORKER_APP_NAME:-churpay-workers}"
DEPLOY_WORKER="${DEPLOY_WORKER:-1}"
API_BASE_URL="${API_BASE_URL:-https://api.churpay.com}"
UPSTREAM_PORT="${UPSTREAM_PORT:-8080}"
UPSTREAM_WAIT_RETRIES="${UPSTREAM_WAIT_RETRIES:-90}"
REMOTE_SCHEMA_CHECKS="${REMOTE_SCHEMA_CHECKS:-1}"
RUN_MIGRATIONS="${RUN_MIGRATIONS:-1}"
# The standby server (deploy/standby/RUNBOOK.md) gets every deploy after the main one, with its background jobs off.
# STANDBY_HOST="" skips it. IS_STANDBY_PASS is set by this script when it calls itself for the standby.
STANDBY_HOST="${STANDBY_HOST-churpay-jnb-standby}"
IS_STANDBY_PASS="${IS_STANDBY_PASS:-0}"
REQUIRE_CLEAN_GIT="${REQUIRE_CLEAN_GIT:-1}"
REQUIRE_TAGGED_RELEASE="${REQUIRE_TAGGED_RELEASE:-1}"
AUTO_TAG_RELEASE="${AUTO_TAG_RELEASE:-1}"
DRY_RUN="${DRY_RUN:-0}"
# The portals (public/admin, public/super, public/support) live in git like the API, so they ship with it.
# Set SYNC_PORTAL_STATIC=0 to keep whatever is on the server.
SYNC_PORTAL_STATIC="${SYNC_PORTAL_STATIC:-1}"
SSH_CONTROL_PATH="${SSH_CONTROL_PATH:-/tmp/cpd-%C}"

REQUIRED_LOCAL_FILES=(
  "package.json"
  "deploy/ecosystem.config.cjs"
)
REQUIRED_NPM_SCRIPTS=(
  "migrate"
  "migrate:drift"
  "migrate:lint"
)

SSH_OPTS=(
  -o ServerAliveInterval=20
  -o ServerAliveCountMax=6
  -o ControlMaster=auto
  -o ControlPersist=600
  -o "ControlPath=${SSH_CONTROL_PATH}"
)

close_control_master() {
  ssh "${SSH_OPTS[@]}" -O exit "${SERVER_HOST}" >/dev/null 2>&1 || true
}
trap close_control_master EXIT

echo "[mac-deploy] local_api_dir=${LOCAL_API_DIR}"
echo "[mac-deploy] server_host=${SERVER_HOST}"
echo "[mac-deploy] remote_dir=${REMOTE_DIR}"

for cmd in rsync ssh npm; do
  command -v "${cmd}" >/dev/null 2>&1 || {
    echo "[mac-deploy] missing required command: ${cmd}" >&2
    exit 1
  }
done

for rel in "${REQUIRED_LOCAL_FILES[@]}"; do
  if [[ ! -f "${LOCAL_API_DIR}/${rel}" ]]; then
    echo "[mac-deploy] missing required file: ${LOCAL_API_DIR}/${rel}" >&2
    exit 1
  fi
done

for script_name in "${REQUIRED_NPM_SCRIPTS[@]}"; do
  if ! node -e 'const fs = require("fs");
const pkg = JSON.parse(fs.readFileSync(process.argv[1], "utf8"));
const scripts = pkg && pkg.scripts ? pkg.scripts : {};
if (!Object.prototype.hasOwnProperty.call(scripts, process.argv[2])) process.exit(1);' \
    "${LOCAL_API_DIR}/package.json" "${script_name}"; then
    echo "[mac-deploy] missing required npm script '${script_name}' in ${LOCAL_API_DIR}/package.json" >&2
    exit 1
  fi
done

if [[ ! -d "${LOCAL_API_DIR}/migrations" ]]; then
  echo "[mac-deploy] missing migrations directory: ${LOCAL_API_DIR}/migrations" >&2
  exit 1
fi

if [[ -z "$(find "${LOCAL_API_DIR}/migrations" -maxdepth 1 -type f -name '*.sql' -print -quit)" ]]; then
  echo "[mac-deploy] no migration SQL files found under ${LOCAL_API_DIR}/migrations" >&2
  exit 1
fi

if git -C "${LOCAL_API_DIR}" rev-parse --is-inside-work-tree >/dev/null 2>&1; then
  GIT_SHA="$(git -C "${LOCAL_API_DIR}" rev-parse --short HEAD)"
  GIT_DIRTY_COUNT="$(git -C "${LOCAL_API_DIR}" status --porcelain -- . | wc -l | awk '{print $1}')"
  GIT_TOTAL_DIRTY_COUNT="$(git -C "${LOCAL_API_DIR}" status --porcelain | wc -l | awk '{print $1}')"
  GIT_RELEASE_TAG="$(git -C "${LOCAL_API_DIR}" tag --points-at HEAD | head -n 1 || true)"
  echo "[mac-deploy] git_sha=${GIT_SHA}"
  echo "[mac-deploy] git_dirty_files=${GIT_DIRTY_COUNT} (scoped to churpay-api)"
  if [[ "${GIT_TOTAL_DIRTY_COUNT}" != "${GIT_DIRTY_COUNT}" ]]; then
    echo "[mac-deploy] git_dirty_files_total=${GIT_TOTAL_DIRTY_COUNT} (non-API changes ignored)"
  fi
  echo "[mac-deploy] git_release_tag=${GIT_RELEASE_TAG:-<none>}"
  if [[ "${REQUIRE_CLEAN_GIT}" == "1" && "${GIT_DIRTY_COUNT}" != "0" ]]; then
    echo "[mac-deploy] refusing deploy because REQUIRE_CLEAN_GIT=1 and churpay-api has uncommitted changes" >&2
    echo "[mac-deploy] commit, stash, or clean churpay-api changes before deploying a tagged API release" >&2
    exit 1
  fi
  if [[ "${REQUIRE_TAGGED_RELEASE}" == "1" && -z "${GIT_RELEASE_TAG}" ]]; then
    if [[ "${AUTO_TAG_RELEASE}" == "1" ]]; then
      # A release tag is the audit trail, not a gate: create it here so a clean HEAD always deploys.
      GIT_RELEASE_TAG="PROD-$(date +%Y%m%d-%H%M)-${GIT_SHA:0:8}"
      git -C "${LOCAL_API_DIR}" tag -a "${GIT_RELEASE_TAG}" -m "Production deploy $(date '+%Y-%m-%d %H:%M') from ${GIT_SHA:0:8}"
      echo "[mac-deploy] tagged HEAD as ${GIT_RELEASE_TAG}"
    else
      echo "[mac-deploy] refusing deploy because REQUIRE_TAGGED_RELEASE=1 and HEAD is not tagged" >&2
      echo "[mac-deploy] create a release tag for this commit before deploying, or set AUTO_TAG_RELEASE=1" >&2
      exit 1
    fi
  fi
fi

# The working lock (founder 2026-11-28: "protect what is working"): the live code and this commit were asked the same
# questions on the same data and every difference was a meant one. scripts/working-lock.mjs writes the pass.
if [[ "${SKIP_WORKING_LOCK:-0}" != "1" ]]; then
  LOCK_HEAD="$(git -C "${LOCAL_API_DIR}" rev-parse HEAD 2>/dev/null || true)"
  if ! grep -q "\"head\":\"${LOCK_HEAD}\"" "${LOCAL_API_DIR}/.working-lock/pass" 2>/dev/null; then
    echo "[mac-deploy] refusing deploy: the working lock has not passed for this commit (${LOCK_HEAD:0:8})" >&2
    echo "[mac-deploy] run: (cd ${LOCAL_API_DIR} && npm run lock)   then deploy again" >&2
    echo "[mac-deploy] only if the lock itself cannot run on this Mac: SKIP_WORKING_LOCK=1" >&2
    exit 1
  fi
  echo "[mac-deploy] working lock passed for ${LOCK_HEAD:0:8}"
fi

echo "[mac-deploy] local migration lint"
npm --prefix "${LOCAL_API_DIR}" run -s migrate:lint

RSYNC_RSH="ssh"
for opt in "${SSH_OPTS[@]}"; do
  RSYNC_RSH+=" $(printf '%q' "${opt}")"
done

RSYNC_ARGS=(
  -az
  --delete
  -e "${RSYNC_RSH}"
  --exclude ".git"
  --exclude "node_modules"
  --exclude ".env"
)
if [[ "${SYNC_PORTAL_STATIC}" != "1" ]]; then
  echo "[mac-deploy] preserving portal static assets on the server (SYNC_PORTAL_STATIC=0)"
  RSYNC_ARGS+=(
    --exclude "public/admin/***"
    --exclude "public/super/***"
    --exclude "public/support/***"
  )
fi
if [[ "${DRY_RUN}" == "1" ]]; then
  RSYNC_ARGS+=(--dry-run)
fi

if [[ "${SYNC_PORTAL_STATIC}" == "1" ]]; then echo "[mac-deploy] portal static assets ship with this deploy"; fi
echo "[mac-deploy] syncing files to production"
rsync "${RSYNC_ARGS[@]}" "${LOCAL_API_DIR}/" "${SERVER_HOST}:${REMOTE_DIR}/"

if [[ "${DRY_RUN}" == "1" ]]; then
  echo "[mac-deploy] dry-run complete"
  exit 0
fi

echo "[mac-deploy] running remote deploy steps"
ssh "${SSH_OPTS[@]}" "${SERVER_HOST}" \
  "REMOTE_DIR='${REMOTE_DIR}' APP_CFG='${APP_CFG}' APP_NAME='${APP_NAME}' WORKER_APP_NAME='${WORKER_APP_NAME}' DEPLOY_WORKER='${DEPLOY_WORKER}' API_BASE_URL='${API_BASE_URL}' UPSTREAM_PORT='${UPSTREAM_PORT}' UPSTREAM_WAIT_RETRIES='${UPSTREAM_WAIT_RETRIES}' REMOTE_SCHEMA_CHECKS='${REMOTE_SCHEMA_CHECKS}' RUN_MIGRATIONS='${RUN_MIGRATIONS}' IS_STANDBY_PASS='${IS_STANDBY_PASS}' bash -s" <<'EOF'
set -euo pipefail

if [[ "${IS_STANDBY_PASS}" == "1" && -e /var/lib/churpay-failover/active ]]; then
  echo "[remote] this standby has taken over and is serving; it was deployed as the main server, nothing to do"
  exit 0
fi

echo "[remote] cwd=${REMOTE_DIR}"
cd "${REMOTE_DIR}"

echo "[remote] install production dependencies"
# npm ci deletes node_modules before installing. When it dies half way (2026-09-23: ENOTEMPTY on dayjs/locale) the
# running API keeps working on modules already in memory, but the tree on disk is broken and the next restart
# crashes. "npm install" cannot repair that (its hidden lockfile says everything is there), so start clean and retry.
if ! npm ci --omit=dev --no-audit --no-fund; then
  echo "[remote] npm ci failed; removing node_modules and retrying once"
  rm -rf node_modules
  npm ci --omit=dev --no-audit --no-fund
fi

echo "[remote] verify every dependency resolves before migrating or reloading"
node -e '
(async () => {
  const deps = Object.keys(require("./package.json").dependencies || {});
  const broken = [];
  for (const name of deps) {
    try { require(name); }
    catch (err) {
      if (err && (err.code === "ERR_REQUIRE_ESM" || err.code === "ERR_PACKAGE_PATH_NOT_EXPORTED")) {
        try { await import(name); continue; } catch (e2) { broken.push(name + " (" + (e2.code || e2.message) + ")"); continue; }
      }
      broken.push(name + " (" + ((err && err.code) || (err && err.message)) + ")");
    }
  }
  if (broken.length) { console.error("[remote] broken install, not reloading: " + broken.join(", ")); process.exit(1); }
  console.log("[remote] " + deps.length + " dependencies load");
  process.exit(0);
})();
'

if [[ "${RUN_MIGRATIONS}" == "1" ]]; then
  echo "[remote] migrate"
  npm run migrate

  echo "[remote] drift check"
  npm run -s migrate:drift
else
  echo "[remote] migrations skipped (the main server ran them)"
fi

echo "[remote] apply pm2 ecosystem (reload-first for api)"
if pm2 describe "${APP_NAME}" >/dev/null 2>&1; then
  pm2 reload "${APP_CFG}" --only "${APP_NAME}" --update-env
else
  pm2 start "${APP_CFG}" --only "${APP_NAME}" --update-env
fi
if [[ "${DEPLOY_WORKER}" == "1" ]]; then
  if pm2 describe "${WORKER_APP_NAME}" >/dev/null 2>&1; then
    pm2 reload "${APP_CFG}" --only "${WORKER_APP_NAME}" --update-env
    echo "[remote] worker app ${WORKER_APP_NAME} reloaded"
  elif pm2 start "${APP_CFG}" --only "${WORKER_APP_NAME}" --update-env; then
    echo "[remote] worker app ${WORKER_APP_NAME} applied"
  else
    echo "[remote] worker app ${WORKER_APP_NAME} is not declared in ecosystem; skipping"
  fi
elif [[ "${IS_STANDBY_PASS}" == "1" ]]; then
  # A standby must never run the background jobs: they would send every reminder and poll every payout twice.
  pm2 delete "${WORKER_APP_NAME}" >/dev/null 2>&1 && echo "[remote] stopped background jobs on the standby" || true
fi
pm2 save

echo "[remote] wait for local upstream health"
upstream_ok=0
for i in $(seq 1 "${UPSTREAM_WAIT_RETRIES}"); do
  if curl -fsS "http://127.0.0.1:${UPSTREAM_PORT}/health" >/dev/null; then
    echo "[remote] local upstream healthy in ${i}s"
    upstream_ok=1
    break
  fi
  sleep 1
done
if [[ "${upstream_ok}" != "1" ]]; then
  # A zero-downtime reload cannot recover from some changes (2026-09-21: the listen address changed, and the new
  # workers could not bind while the old ones held the port). Do not leave production down: restart fully, once.
  echo "[remote] reload did not come up; restarting ${APP_NAME:-churpay-api} fully" >&2
  pm2 restart "${APP_NAME:-churpay-api}" --update-env >/dev/null 2>&1 || true
  for i in $(seq 1 30); do
    if curl -fsS "http://127.0.0.1:${UPSTREAM_PORT}/health" >/dev/null 2>&1; then
      echo "[remote] healthy after a full restart (${i}s)"
      upstream_ok=1
      pm2 save >/dev/null 2>&1 || true
      break
    fi
    sleep 1
  done
fi
if [[ "${upstream_ok}" != "1" ]]; then
  echo "[remote] local upstream did not become healthy, even after a full restart" >&2
  exit 1
fi

echo "[remote] public health check"
curl -fsS "${API_BASE_URL}/health" >/dev/null

if [[ "${REMOTE_SCHEMA_CHECKS}" == "1" ]]; then
  echo "[remote] schema checks"
  DATABASE_URL="$(sed -n 's/^DATABASE_URL=//p' /etc/churpay/churpay-api.env | head -n1)"
  for table in payment_events webhook_inbox payment_reconciliation_incidents webhook_alert_incidents church_growth_auto_campaign_runs church_whatsapp_settings church_whatsapp_templates notification_delivery_events; do
    has_table="$(psql "${DATABASE_URL}" -At -c "select to_regclass('public.${table}') is not null;")"
    if [[ "${has_table}" != "t" ]]; then
      echo "[remote] missing required table: ${table}" >&2
      exit 1
    fi
  done
  echo "[remote] schema checks passed"
fi

echo "[remote] deployed successfully"
EOF

echo "[mac-deploy] deploy complete"

if [[ "${IS_STANDBY_PASS}" != "1" && -n "${STANDBY_HOST}" && "${DRY_RUN}" != "1" ]]; then
  if ssh -o ConnectTimeout=8 -o BatchMode=yes "${STANDBY_HOST}" true >/dev/null 2>&1; then
    echo "[mac-deploy] standby ${STANDBY_HOST}: HTTPS certificates from the main server"
    # renewals happen on the server holding the address; the standby needs them to take over
    if ssh "${SSH_OPTS[@]}" "${SERVER_HOST}" "sudo tar -C / -czf - etc/letsencrypt" \
      | ssh "${STANDBY_HOST}" "sudo tar -C / -xzf - && sudo nginx -t -q && sudo systemctl reload nginx"; then
      echo "[mac-deploy] standby certificates current"
    else
      echo "[mac-deploy] WARNING: could not copy certificates to the standby" >&2
    fi
    echo "[mac-deploy] standby ${STANDBY_HOST}: same code, background jobs off"
    if IS_STANDBY_PASS=1 SERVER_HOST="${STANDBY_HOST}" DEPLOY_WORKER=0 RUN_MIGRATIONS=0 REMOTE_SCHEMA_CHECKS=0 AUTO_TAG_RELEASE=0 \
      "${SCRIPT_DIR}/deploy-prod-from-mac.sh"; then
      echo "[mac-deploy] standby deployed"
    else
      echo "[mac-deploy] WARNING: standby deploy failed; the main server is deployed and serving" >&2
    fi
  else
    echo "[mac-deploy] WARNING: standby ${STANDBY_HOST} is not reachable; it is running older code (deploy/standby/RUNBOOK.md)" >&2
  fi
fi
