#!/usr/bin/env bash
# Build the Astro site and publish it to churpay.com on the droplet.
#   churpay-site/scripts/publish-site.sh            build, upload, install nginx config, reload, verify
#   SKIP_BUILD=1 …                                   upload the existing dist/
#   DRY_RUN=1 …                                      show what would change, touch nothing
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# churpay.com moved to Google Cloud Johannesburg on 2026-09-21 ("churpay-jnb" is an ~/.ssh/config alias).
REMOTE="${REMOTE:-churpay-jnb}"
REMOTE_DIR="${REMOTE_DIR:-/var/www/churpay/site-astro}"
NGINX_SITE="${NGINX_SITE:-/etc/nginx/sites-available/churpay-web}"
CONF="$HERE/deploy/nginx-churpay.conf"

log() { printf '[site] %s\n' "$*"; }

if [[ "${SKIP_BUILD:-0}" != "1" ]]; then
  log "building"
  (cd "$HERE" && npm run build >/dev/null)
fi
[[ -f "$HERE/dist/index.html" ]] || { echo "[site] dist/index.html missing; build failed" >&2; exit 1; }
grep -Eq "Sunday,( |<br>)(<b>)?sorted" "$HERE/dist/index.html" || { echo "[site] dist/index.html is not the locked site" >&2; exit 1; }

if [[ "${DRY_RUN:-0}" == "1" ]]; then
  rsync -avzn --delete "$HERE/dist/" "$REMOTE:$REMOTE_DIR/" | tail -20
  exit 0
fi

publish_to() {
local REMOTE="$1"
log "uploading dist/ to $REMOTE:$REMOTE_DIR"
ssh "$REMOTE" "mkdir -p '$REMOTE_DIR'"
rsync -az --delete "$HERE/dist/" "$REMOTE:$REMOTE_DIR/"

log "installing nginx config on $REMOTE"
scp -q "$CONF" "$REMOTE:/tmp/churpay-web.nginx"
ssh "$REMOTE" bash -s <<EOF
set -e
STAMP=\$(date +%Y%m%d%H%M)
if [[ -f "$NGINX_SITE" ]] && ! cmp -s /tmp/churpay-web.nginx "$NGINX_SITE"; then sudo cp "$NGINX_SITE" "$NGINX_SITE.bak-\$STAMP"; fi
sudo cp /tmp/churpay-web.nginx "$NGINX_SITE"
sudo ln -sf "$NGINX_SITE" /etc/nginx/sites-enabled/churpay-web
sudo nginx -t
sudo systemctl reload nginx
echo "[site] nginx reloaded"
EOF
}
publish_to "$REMOTE"

# The standby server (churpay-api/deploy/standby/RUNBOOK.md) carries the site too, so it can take over.
STANDBY="${STANDBY-churpay-jnb-standby}"
if [[ -n "$STANDBY" ]]; then
  if ssh -o ConnectTimeout=8 -o BatchMode=yes "$STANDBY" true >/dev/null 2>&1; then
    publish_to "$STANDBY" || echo "[site] WARNING: standby $STANDBY not updated" >&2
  else
    echo "[site] WARNING: standby $STANDBY not reachable; it keeps the previous site" >&2
  fi
fi

log "verifying"
check() { local url="$1" want="$2"; local out; out=$(curl -s -m 15 -o /dev/null -w '%{http_code} %{redirect_url}' "$url"); printf '  %-42s %s\n' "$url" "$out"; [[ "$out" == $want* ]] || { echo "[site] unexpected for $url (wanted $want)" >&2; return 1; }; }
check https://churpay.com/ 200
check https://churpay.com/pricing 200
check https://churpay.com/book-demo 200
check https://churpay.com/contact 200
check https://churpay.com/status 200
check https://churpay.com/onboarding 200
check https://churpay.com/legal/privacy 200
check "https://churpay.com/give" "302 https://api.churpay.com/g/launch"
check https://www.churpay.com/ "301 https://churpay.com/"
check https://churpay.com/no-such-page 404
check https://churpay.com/admin "302 https://api.churpay.com/admin/"
check https://churpay.com/og/sunday.png 200
check https://churpay.com/check-in 200
curl -s -m 15 https://churpay.com/ | grep -Ec "Sunday,( |<br>)(<b>)?sorted" >/dev/null && log "home is the locked site" || { echo "[site] home is not the locked site" >&2; exit 1; }
curl -s -m 15 https://churpay.com/paystack-review | grep -ci "/assets/index" >/dev/null && log "previous site still backs /paystack-review" || log "warning: the previous site is not answering behind /paystack-review"
log "done"
