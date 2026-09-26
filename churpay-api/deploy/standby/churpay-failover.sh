#!/usr/bin/env bash
# Standby takeover (deploy/standby/RUNBOOK.md). Runs every 30 s on the STANDBY server from churpay-failover.timer.
# When the main server has failed every check for FAIL_LIMIT runs in a row, this:
#   1. stops the main server, so its background jobs (reminders, payouts, digests) can never run twice;
#   2. moves the public address (34.35.48.102, so no DNS or certificate change) onto this server;
#   3. starts the background jobs here once the main server is confirmed stopped;
#   4. emails the owner.
# It never hands the address back by itself: going back is a person's decision (RUNBOOK.md).
set -uo pipefail

CONF=/etc/churpay/failover.env
# shellcheck disable=SC1090
[ -r "$CONF" ] && . "$CONF"
PROJECT="${PROJECT:-churpay-30082}"
PUBLIC_IP="${PUBLIC_IP:-34.35.48.102}"
FAIL_LIMIT="${FAIL_LIMIT:-6}"
APP_USER="${APP_USER:-mzizimzwakhe}"
APP_DIR="${APP_DIR:-/var/www/churpay/repo/churpay-api}"
PORT="${PORT:-8080}"
: "${PRIMARY:?set in $CONF}" "${PRIMARY_ZONE:?set in $CONF}" "${PRIMARY_INTERNAL_IP:?set in $CONF}" "${SELF:?set in $CONF}" "${SELF_ZONE:?set in $CONF}"

STATE=/var/lib/churpay-failover
mkdir -p "$STATE"
log() { echo "[failover] $*"; }
as_app() { runuser -u "$APP_USER" -- bash -lc "$*"; }
gc() { timeout 150 gcloud --quiet --project "$PROJECT" "$@"; }

# Planned work on the main server: `sudo touch /var/lib/churpay-failover/disabled` first, remove it after.
[ -e "$STATE/disabled" ] && exit 0

main_is_answering() {
  # Either road answering means the main server is alive: over Google's internal network straight to its nginx,
  # or the public address. Only when both fail is it down (not a blip on one path).
  curl -fsS -m 6 -k --resolve "api.churpay.com:443:${PRIMARY_INTERNAL_IP}" https://api.churpay.com/api/health >/dev/null 2>&1 && return 0
  curl -fsS -m 6 https://api.churpay.com/api/health >/dev/null 2>&1 && return 0
  return 1
}

start_jobs_if_main_stopped() {
  local status
  status="$(gc compute instances describe "$PRIMARY" --zone "$PRIMARY_ZONE" --format='value(status)' 2>/dev/null)"
  case "$status" in
    TERMINATED|STOPPED|SUSPENDED) ;;
    *) log "main server is '${status:-unknown}'; background jobs wait until it is confirmed stopped"; return 0 ;;
  esac
  if as_app "cd '$APP_DIR' && pm2 start deploy/ecosystem.config.cjs --only churpay-workers --update-env && pm2 save"; then
    touch "$STATE/jobs-started"
    log "background jobs started on $SELF"
  fi
}

take_over() {
  touch "$STATE/active"
  date -Is > "$STATE/took-over-at"
  log "main server $PRIMARY is down; taking over"

  gc compute instances stop "$PRIMARY" --zone "$PRIMARY_ZONE" || log "could not stop $PRIMARY yet (jobs will not start here until it is stopped)"

  local theirs mine
  theirs="$(gc compute instances describe "$PRIMARY" --zone "$PRIMARY_ZONE" --format='value(networkInterfaces[0].accessConfigs[0].name)' 2>/dev/null)"
  if [ -n "$theirs" ]; then
    gc compute instances delete-access-config "$PRIMARY" --zone "$PRIMARY_ZONE" --access-config-name "$theirs" || log "could not free $PUBLIC_IP from $PRIMARY"
  fi
  mine="$(gc compute instances describe "$SELF" --zone "$SELF_ZONE" --format='value(networkInterfaces[0].accessConfigs[0].name)' 2>/dev/null)"
  if [ -n "$mine" ]; then
    gc compute instances delete-access-config "$SELF" --zone "$SELF_ZONE" --access-config-name "$mine" || true
  fi
  # Google APIs stay reachable without a public address (Private Google Access on the subnet).
  if gc compute instances add-access-config "$SELF" --zone "$SELF_ZONE" --access-config-name external-nat --address "$PUBLIC_IP"; then
    log "$PUBLIC_IP is now on $SELF"
  else
    log "COULD NOT move $PUBLIC_IP here; putting back a temporary address so this server keeps its internet"
    gc compute instances add-access-config "$SELF" --zone "$SELF_ZONE" --access-config-name external-nat || true
  fi

  # Certificates renew from whichever server holds the address.
  systemctl enable --now certbot.timer 2>/dev/null || systemctl enable --now snap.certbot.renew.timer 2>/dev/null || true

  start_jobs_if_main_stopped
  as_app "cd '$APP_DIR' && node scripts/failover-notice.mjs '$PRIMARY' '$SELF'" || log "notice email failed"
}

if [ -e "$STATE/active" ]; then
  # Already took over. Keep trying to start the background jobs until the main server is confirmed stopped.
  [ -e "$STATE/jobs-started" ] || start_jobs_if_main_stopped
  exit 0
fi

if main_is_answering; then
  rm -f "$STATE/fails"
  exit 0
fi

fails=$(( $(cat "$STATE/fails" 2>/dev/null || echo 0) + 1 ))
echo "$fails" > "$STATE/fails"
log "main server failed check $fails of $FAIL_LIMIT"
[ "$fails" -lt "$FAIL_LIMIT" ] && exit 0

if ! curl -fsS -m 5 "http://127.0.0.1:${PORT}/health" >/dev/null 2>&1; then
  log "this server is not healthy either; not taking over"
  exit 0
fi
take_over
