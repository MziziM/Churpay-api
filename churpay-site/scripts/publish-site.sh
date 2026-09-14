#!/usr/bin/env bash
# Build the Astro site and publish it to churpay.com on the droplet.
#   churpay-site/scripts/publish-site.sh            build, upload, install nginx config, reload, verify
#   SKIP_BUILD=1 …                                   upload the existing dist/
#   DRY_RUN=1 …                                      show what would change, touch nothing
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
REMOTE="${REMOTE:-root@178.62.81.206}"
REMOTE_DIR="${REMOTE_DIR:-/var/www/churpay/site-astro}"
NGINX_SITE="${NGINX_SITE:-/etc/nginx/sites-available/churpay-web}"
CONF="$HERE/deploy/nginx-churpay.conf"

log() { printf '[site] %s\n' "$*"; }

if [[ "${SKIP_BUILD:-0}" != "1" ]]; then
  log "building"
  (cd "$HERE" && npm run build >/dev/null)
fi
[[ -f "$HERE/dist/index.html" ]] || { echo "[site] dist/index.html missing; build failed" >&2; exit 1; }
grep -q "Sunday, sorted" "$HERE/dist/index.html" || { echo "[site] dist/index.html is not the locked site" >&2; exit 1; }

if [[ "${DRY_RUN:-0}" == "1" ]]; then
  rsync -avzn --delete "$HERE/dist/" "$REMOTE:$REMOTE_DIR/" | tail -20
  exit 0
fi

log "uploading dist/ to $REMOTE:$REMOTE_DIR"
ssh "$REMOTE" "mkdir -p '$REMOTE_DIR'"
rsync -az --delete "$HERE/dist/" "$REMOTE:$REMOTE_DIR/"

log "installing nginx config"
scp -q "$CONF" "$REMOTE:/tmp/churpay-web.nginx"
ssh "$REMOTE" bash -s <<EOF
set -e
STAMP=\$(date +%Y%m%d%H%M)
if [[ -f "$NGINX_SITE" ]] && ! cmp -s /tmp/churpay-web.nginx "$NGINX_SITE"; then cp "$NGINX_SITE" "$NGINX_SITE.bak-\$STAMP"; fi
cp /tmp/churpay-web.nginx "$NGINX_SITE"
ln -sf "$NGINX_SITE" /etc/nginx/sites-enabled/churpay-web
nginx -t
systemctl reload nginx
echo "[site] nginx reloaded"
EOF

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
curl -s -m 15 https://churpay.com/ | grep -q "Sunday, sorted" && log "home is the locked site" || { echo "[site] home is not the locked site" >&2; exit 1; }
curl -s -m 15 https://churpay.com/onboarding | grep -qi "<div id=\"root\"\|churpay-web\|/assets/index" && log "onboarding still served by the previous site" || log "warning: could not confirm the previous site behind /onboarding"
log "done"
