#!/usr/bin/env bash
# Cutover step 4 — after Johannesburg has its certificates: make London's nginx forward every API request to
# Johannesburg over HTTPS. DNS records were cached for four hours, so for a while some phones and networks
# still arrive in London; this keeps them working instead of showing errors.
# To undo:  ROLLBACK=1 bash cutover-4-london-forward.sh
set -euo pipefail
LONDON="${LONDON:-root@178.62.81.206}"
NEW_IP="${NEW_IP:-34.35.48.102}"

ssh "$LONDON" NEW_IP="$NEW_IP" ROLLBACK="${ROLLBACK:-0}" bash -s <<'EOF'
set -e
LINK="$(grep -rl "server_name api.churpay.com" /etc/nginx/sites-enabled/ | head -1)"
[ -n "$LINK" ] || { echo "[london] could not find the api.churpay.com nginx site" >&2; exit 1; }
CONF="$(readlink -f "$LINK")"
if [ "$ROLLBACK" = "1" ]; then
  LAST="$(ls -t "$CONF".before-jnb-* 2>/dev/null | head -1)"
  [ -n "$LAST" ] || { echo "[london] no backup to restore" >&2; exit 1; }
  cp "$LAST" "$CONF"; nginx -t && systemctl reload nginx; echo "[london] restored $LAST"; exit 0
fi
BACKUP="$CONF.before-jnb-$(date +%Y%m%d%H%M)"
cp "$CONF" "$BACKUP"
sed -i -E "s#proxy_pass http://127\.0\.0\.1:8080#proxy_pass https://$NEW_IP#g" "$CONF"
if ! grep -q "proxy_ssl_server_name" "$CONF"; then
  awk -v done=0 '{print} /listen 443 ssl/ && !done {print "  proxy_ssl_server_name on;"; print "  proxy_ssl_name api.churpay.com;"; done=1}' "$CONF" > "$CONF.tmp" && mv "$CONF.tmp" "$CONF"
fi
if ! nginx -t 2>/tmp/nginx-forward.log; then
  cat /tmp/nginx-forward.log >&2; cp "$BACKUP" "$CONF"; echo "[london] nginx rejected the change; the original config is back" >&2; exit 1
fi
systemctl reload nginx
echo "[london] forwarding api.churpay.com to $NEW_IP ($(grep -c "proxy_pass https://$NEW_IP" "$CONF") locations)"
echo -n "[london] health through London now: "; curl -s -m 15 --resolve api.churpay.com:443:127.0.0.1 https://api.churpay.com/health; echo
EOF
