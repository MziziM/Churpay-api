#!/usr/bin/env bash
# Puts WAPPoint's read-only API token on the main and standby servers and switches the nightly WAPPoint check on:
#   WAPPOINT_API_TOKEN=<the token>   WAPPOINT_CHECK_ENABLED=1
# The token is made in WAPPoint's portal (portal.wappoint.co.za › API Documentation), read-only, for Transactions and
# Paid Transactions. Run this from the Mac's Terminal. The token is asked for with the typing hidden, so it never
# goes into chat, a file on the Mac or the shell history. Keeps a backup of the settings file; prints 2 per server.
set -euo pipefail
read -rsp "Paste the WAPPoint API token (hidden), then press Enter: " WP_TOKEN; echo
WP_TOKEN="$(printf '%s' "$WP_TOKEN" | tr -d '[:space:]')"
if [[ ${#WP_TOKEN} -lt 16 || ! "$WP_TOKEN" =~ ^[A-Za-z0-9._~+/=|:-]+$ ]]; then
  echo "That does not look like an API token (at least 16 letters, digits or . _ - + / = | :). Nothing was changed." >&2
  exit 1
fi
for HOST in churpay-jnb churpay-jnb-standby; do
  printf '%s: ' "$HOST"
  # the token travels inside the encrypted ssh connection, on standard input, never on a command line
  printf '%s\n' "$WP_TOKEN" | ssh -o ConnectTimeout=15 "$HOST" 'read -r k; f=/etc/churpay/churpay-api.env
    cp -p "$f" "$f.bak-wappoint-$(date +%Y%m%d)"
    sed -i "/^WAPPOINT_API_TOKEN=/d;/^WAPPOINT_CHECK_ENABLED=/d" "$f"
    printf "%s\n" "WAPPOINT_CHECK_ENABLED=1" "WAPPOINT_API_TOKEN=$k" >> "$f"
    grep -c "^WAPPOINT_" "$f"'
done
unset WP_TOKEN
echo "Done. Tell Claude 'done' so it can reload the servers and check."
