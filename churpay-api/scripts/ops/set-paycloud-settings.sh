#!/usr/bin/env bash
# Puts WAPPoint's PayCloud AppID and gateway PUBLIC key (2026-11-09) in the settings file on the main and standby servers.
# Run from the Mac's Terminal (not inside a server). Keeps a backup, replaces old PayCloud lines, prints 2 per server.
# Both values are safe to share: the AppID is an identifier and the gateway key is a public key.
set -euo pipefail
APP_ID="wz725d20e41d95bbb6"
GATEWAY_KEY="MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEA2m4nkQKyQAxJc8VVsz/L6qVbtDWRTBolUK8Dwhi9wH6aygA6363PVNEPM8eRI5W19ssCyfdtNFy6DRAureoYV053ETPUefEA5bHDOQnjbb9PuNEfT651v8cqwEaTptaxj2zujsWI8Ad3R50EyQHsskQWms/gv2aB36XUM4vyOIk4P1f3dxtqigH0YROEYiuwFFqsyJuNSjJzNbCmfgqlQv/+pE/pOV9MIQe0CAdD26JF10QpSssEwKgvKvnXPUynVu09cjSEipev5cLJSApKSDZxrRjSFBXrh6nzg8JK05ehkI8wdsryRUneh0PGN0PgYLP/wjKiqlgTJaItxnb/JQIDAQAB"
for HOST in churpay-jnb churpay-jnb-standby; do
  printf '%s: ' "$HOST"
  ssh "$HOST" "f=/etc/churpay/churpay-api.env
    cp -p \"\$f\" \"\$f.bak-20261109\"
    sed -i '/^PAYCLOUD_APP_ID=/d;/^PAYCLOUD_GATEWAY_PUBLIC_KEY=/d' \"\$f\"
    printf '%s\n' 'PAYCLOUD_APP_ID=${APP_ID}' 'PAYCLOUD_GATEWAY_PUBLIC_KEY=${GATEWAY_KEY}' >> \"\$f\"
    grep -c '^PAYCLOUD_' \"\$f\""
done
echo "Done. Tell Claude 'done' so it can reload the servers and check."
