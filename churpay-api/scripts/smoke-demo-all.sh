#!/usr/bin/env bash
# Run every smoke test against the demo church, from the server:
#   ssh churpay-jnb
#   cd /var/www/churpay/repo/churpay-api && bash scripts/smoke-demo-all.sh
# It asks for the demo admin's password (hidden), signs in as demo.admin@churpay.com (demo admins have no emailed code),
# refuses to go on unless that account's church is the demo church, runs each `npm run smoke:*`, prints a summary and
# removes the token it wrote. Test records land in the demo church only; clean them with
#   node scripts/clean-smoke-records.mjs --join-code <demo join code> [--delete --confirm <demo join code>]
set -uo pipefail
cd "$(dirname "$0")/.."

BASE_URL="${BASE_URL:-https://api.churpay.com}"
DEMO_ADMIN="${DEMO_ADMIN_IDENTIFIER:-demo.admin@churpay.com}"
TOKEN_FILE="$(mktemp /tmp/churpay-demo-admin-token.XXXXXX)"
chmod 600 "$TOKEN_FILE"
trap 'rm -f "$TOKEN_FILE"' EXIT

if [[ -z "${ADMIN_TOKEN:-}" ]]; then
  read -rsp "Password for ${DEMO_ADMIN}: " DEMO_PASSWORD; echo
  payload="$(jq -nc --arg identifier "$DEMO_ADMIN" --arg password "$DEMO_PASSWORD" '{identifier:$identifier,password:$password}')"
  unset DEMO_PASSWORD
  ADMIN_TOKEN="$(curl -sS -H 'content-type: application/json' -d "$payload" "$BASE_URL/api/auth/login/admin" | jq -r '.token // empty')"
  unset payload
  [[ -n "$ADMIN_TOKEN" ]] || { echo "[smoke-demo] sign-in failed for ${DEMO_ADMIN}"; exit 1; }
fi
printf '%s' "$ADMIN_TOKEN" > "$TOKEN_FILE"
export BASE_URL ADMIN_TOKEN ADMIN_TOKEN_FILE="$TOKEN_FILE"

node scripts/lib/smoke-demo-guard.mjs || exit 2
JOIN_CODE="$(curl -sS -H "authorization: Bearer $ADMIN_TOKEN" "$BASE_URL/api/auth/church/me" | jq -r '.church.joinCode // empty')"
export TEST_JOIN_CODE="${TEST_JOIN_CODE:-$JOIN_CODE}"
echo "[smoke-demo] demo church ${TEST_JOIN_CODE}; running every smoke:* script"

passed=(); failed=()
for name in $(jq -r '.scripts | keys[] | select(startswith("smoke:"))' package.json); do
  [[ "$name" == "smoke:prod" || "$name" == "smoke:ticket:e2e" || "$name" == "smoke:whatsapp:admin" ]] && continue
  if npm run -s "$name" > "/tmp/smoke-demo-${name//:/_}.log" 2>&1; then
    passed+=("$name")
  else
    failed+=("$name")
  fi
done
ADMIN_IDENTIFIER="" MEMBER_IDENTIFIER="" REQUIRE_MEMBER_LOGIN=0 \
  bash scripts/smoke-prod.sh > /tmp/smoke-demo-smoke_prod.log 2>&1 && passed+=("smoke:prod") || failed+=("smoke:prod")

echo
echo "[smoke-demo] passed ${#passed[@]}, failed ${#failed[@]}"
for name in "${failed[@]}"; do
  echo "  failed: $name  (last lines of /tmp/smoke-demo-${name//:/_}.log)"
  tail -n 3 "/tmp/smoke-demo-${name//:/_}.log" | sed 's/^/      /'
done
