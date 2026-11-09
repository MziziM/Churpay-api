#!/usr/bin/env bash
# Puts the Halo Dot (Tap on Phone) settings on the main and standby servers (2026-11-09): HALO_ENV=prod and the
# API key from the Halo merchant portal (Backoffice › Users › Generate API Key).
# Run from the Mac's Terminal (not inside a server). The key is asked for with the typing hidden, so it never goes
# into chat, a file on the Mac or the shell history. Keeps a backup of the settings file; prints 2 per server.
set -euo pipefail
read -rsp "Paste the Halo API key (hidden), then press Enter: " HALO_KEY; echo
HALO_KEY="$(printf '%s' "$HALO_KEY" | tr -d '[:space:]')"
if [[ ${#HALO_KEY} -lt 8 || ! "$HALO_KEY" =~ ^[A-Za-z0-9._~+/=-]+$ ]]; then
  echo "That does not look like a Halo API key (letters, digits and . _ - + / = only). Nothing was changed." >&2
  exit 1
fi
for HOST in churpay-jnb churpay-jnb-standby; do
  printf '%s: ' "$HOST"
  # the key travels inside the encrypted ssh connection, on standard input, never on a command line
  printf '%s\n' "$HALO_KEY" | ssh "$HOST" 'read -r k; f=/etc/churpay/churpay-api.env
    cp -p "$f" "$f.bak-halo-20261109"
    sed -i "/^HALO_ENV=/d;/^HALO_API_KEY=/d" "$f"
    printf "%s\n" "HALO_ENV=prod" "HALO_API_KEY=$k" >> "$f"
    grep -c "^HALO_" "$f"'
done
unset HALO_KEY
echo "Done. Tell Claude 'done' so it can reload the servers and check."
