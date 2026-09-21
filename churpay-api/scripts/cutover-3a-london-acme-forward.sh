#!/usr/bin/env bash
# Cutover step 3a — one of the DNS provider's nameservers is slow to publish the new address, so Let's Encrypt
# sometimes still arrives in London. This makes London hand the certificate challenge path (and only that path)
# to Johannesburg, so the certificates can be issued without waiting for DNS. Challenge tokens are public, so
# plain HTTP between the two servers is fine for this path.
# To undo:  ROLLBACK=1 bash cutover-3a-london-acme-forward.sh
set -euo pipefail
LONDON="${LONDON:-root@178.62.81.206}"
NEW_IP="${NEW_IP:-34.35.48.102}"

ssh "$LONDON" NEW_IP="$NEW_IP" ROLLBACK="${ROLLBACK:-0}" bash -s <<'EOF'
set -e
changed=0
for name in api.churpay.com churpay.com; do
  LINK="$(grep -RlE "server_name[^;]*[ \t]$name([ \t;]|$)" /etc/nginx/sites-enabled/ | head -1)"
  [ -n "$LINK" ] || { echo "[london] no nginx site found for $name" >&2; continue; }
  CONF="$(readlink -f "$LINK")"
  if [ "$ROLLBACK" = "1" ]; then
    LAST="$(ls -t "$CONF".before-acme-* 2>/dev/null | head -1)"; [ -n "$LAST" ] && cp "$LAST" "$CONF" && echo "[london] restored $CONF"
    continue
  fi
  if grep -q "acme-challenge" "$CONF"; then echo "[london] $CONF already forwards the challenge"; continue; fi
  cp "$CONF" "$CONF.before-acme-$(date +%Y%m%d%H%M%S)"
  # Insert the location right after every "listen 443" line's server block opening: one per TLS server block.
  awk -v ip="$NEW_IP" '{print} /listen 443 ssl/ && !seen[FILENAME, blk] {print "  location ^~ /.well-known/acme-challenge/ { proxy_pass http://" ip "; proxy_set_header Host $host; }"; seen[FILENAME, blk]=1} /^}/ {blk++}' "$CONF" > "$CONF.tmp" && mv "$CONF.tmp" "$CONF"
  changed=1
  echo "[london] $CONF now forwards /.well-known/acme-challenge/ to $NEW_IP"
done
if ! nginx -t 2>/tmp/nginx-acme.log; then
  cat /tmp/nginx-acme.log >&2
  for f in /etc/nginx/sites-available/*.before-acme-*; do [ -f "$f" ] && cp "$f" "${f%%.before-acme-*}"; done
  echo "[london] nginx rejected the change; originals restored" >&2; exit 1
fi
systemctl reload nginx
echo "[london] nginx reloaded"
EOF
