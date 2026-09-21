#!/usr/bin/env bash
# Cutover step 3 of 3 — once DNS points at Johannesburg: issue the certificates, install the production
# nginx configs (the same files London runs) and verify over HTTPS.
set -euo pipefail
JNB="${JNB:-churpay-jnb}"
NEW_IP="${NEW_IP:-34.35.48.102}"
EMAIL="${EMAIL:-churpayonline@gmail.com}"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SITE_CONF="$HERE/../churpay-site/deploy/nginx-churpay.conf"
API_CONF="$HERE/deploy/nginx.churpay-api.conf"

echo "[tls] waiting for DNS to answer $NEW_IP"
for name in api.churpay.com churpay.com www.churpay.com; do
  for i in $(seq 1 60); do
    # Ask the authoritative nameserver: public resolvers may hold the old answer for hours, Let's Encrypt does not.
    got="$(nslookup -type=A "$name" ns.dns1.co.za 2>/dev/null | awk '/^Address: /{print $2}' | tail -1)"
    [[ "$got" == "$NEW_IP" ]] && { echo "  $name -> $got"; break; }
    [[ $i == 60 ]] && { echo "  $name still answers ${got:-nothing}; change the record and run this again" >&2; exit 1; }
    sleep 10
  done
done

echo "[tls] issuing certificates"
ssh "$JNB" "sudo certbot certonly --nginx --non-interactive --agree-tos -m '$EMAIL' --keep-until-expiring -d api.churpay.com && sudo certbot certonly --nginx --non-interactive --agree-tos -m '$EMAIL' --keep-until-expiring -d churpay.com -d www.churpay.com"

echo "[tls] installing the production nginx configs"
scp -q "$API_CONF" "$JNB:/tmp/churpay-api.nginx"
scp -q "$SITE_CONF" "$JNB:/tmp/churpay-web.nginx"
ssh "$JNB" bash -s <<'EOF'
set -e
sudo cp /etc/nginx/sites-available/churpay-api /etc/nginx/sites-available/churpay-api.http-only
sudo cp /etc/nginx/sites-available/churpay-web /etc/nginx/sites-available/churpay-web.http-only
sudo cp /tmp/churpay-api.nginx /etc/nginx/sites-available/churpay-api
sudo cp /tmp/churpay-web.nginx /etc/nginx/sites-available/churpay-web
if ! sudo nginx -t 2>/tmp/nginx-test.log; then
  cat /tmp/nginx-test.log >&2
  sudo cp /etc/nginx/sites-available/churpay-api.http-only /etc/nginx/sites-available/churpay-api
  sudo cp /etc/nginx/sites-available/churpay-web.http-only /etc/nginx/sites-available/churpay-web
  echo "[tls] nginx rejected the config; the HTTP-only versions are back in place" >&2
  exit 1
fi
sudo systemctl reload nginx
sudo systemctl enable --now certbot.timer >/dev/null 2>&1 || true
echo "[tls] nginx reloaded with TLS"
EOF

echo "[tls] verifying over HTTPS"
check() { local host; host="$(echo "$1" | sed -E 's#https://([^/]+).*#\1#')"; printf '  %-46s %s\n' "$1" "$(curl -s -m 20 -o /dev/null -w '%{http_code} %{remote_ip}' --resolve "$host:443:$NEW_IP" "$1")"; }
check https://api.churpay.com/health
check https://api.churpay.com/admin/beta.html
check https://api.churpay.com/g/test
check https://churpay.com/
check https://churpay.com/onboarding
check https://www.churpay.com/
echo "[tls] done"
