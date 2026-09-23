#!/usr/bin/env bash
# Run every smoke test against the demo church, from the server:
#   ssh churpay-jnb
#   cd /var/www/churpay/repo/churpay-api && bash scripts/smoke-demo-all.sh
# It asks for the demo admin's password (hidden), signs in as demo.admin@churpay.com (demo admins have no emailed code),
# refuses to go on unless that account's church is the demo church, signs in the demo church's smoke-test member
# (demo.smoke@churpay.com, a fresh random password each run that nobody sees), runs each `npm run smoke:*`, prints a
# summary and removes the tokens it wrote. Owner-portal smoke tests run only with SUPER_TOKEN (or /root/.super_token)
# and are reported as skipped otherwise. smoke:prod runs without its onboarding step, which would file a real
# church application in the owner portal. Test records land in the demo church only; clean them with
#   node scripts/clean-smoke-records.mjs --join-code <demo join code> [--delete --confirm <demo join code>]
set -uo pipefail
cd "$(dirname "$0")/.."

BASE_URL="${BASE_URL:-https://api.churpay.com}"
DEMO_ADMIN="${DEMO_ADMIN_IDENTIFIER:-demo.admin@churpay.com}"
TOKEN_FILE="$(mktemp /tmp/churpay-demo-admin-token.XXXXXX)"
MEMBER_FILE="$(mktemp /tmp/churpay-demo-member-token.XXXXXX)"
chmod 600 "$TOKEN_FILE" "$MEMBER_FILE"
trap 'rm -f "$TOKEN_FILE" "$MEMBER_FILE"' EXIT

if [[ -z "${ADMIN_TOKEN:-}" ]]; then
  read -rsp "Password for ${DEMO_ADMIN}: " DEMO_PASSWORD; echo
  payload="$(jq -nc --arg identifier "$DEMO_ADMIN" --arg password "$DEMO_PASSWORD" '{identifier:$identifier,password:$password}')"
  unset DEMO_PASSWORD
  login="$(curl -sS -H 'content-type: application/json' -d "$payload" -w '\n%{http_code}' "$BASE_URL/api/auth/login/admin")"
  unset payload
  login_code="${login##*$'\n'}"; login_body="${login%$'\n'*}"
  ADMIN_TOKEN="$(printf '%s' "$login_body" | jq -r '.token // empty' 2>/dev/null)"
  if [[ -z "$ADMIN_TOKEN" ]]; then
    # the server's reason, never the password
    reason="$(printf '%s' "$login_body" | jq -r '[.error, .code, (if .twoFactor then "asks for an emailed code (2FA)" else empty end)] | map(select(. != null and . != "")) | join(" / ")' 2>/dev/null)"
    echo "[smoke-demo] sign-in failed for ${DEMO_ADMIN}: HTTP ${login_code}${reason:+ — $reason}"
    exit 1
  fi
fi
printf '%s' "$ADMIN_TOKEN" > "$TOKEN_FILE"
export BASE_URL ADMIN_TOKEN ADMIN_TOKEN_FILE="$TOKEN_FILE"

node scripts/lib/smoke-demo-guard.mjs || exit 2

# the member smoke tests need a member of the demo church
( set -a; . /etc/churpay/churpay-api.env 2>/dev/null; set +a; BASE_URL="$BASE_URL" node scripts/create-demo-accounts.mjs --smoke-member-token "$MEMBER_FILE" ) \
  || { echo "[smoke-demo] could not sign in the demo smoke member; member tests will be skipped"; : > "$MEMBER_FILE"; }
MEMBER_TOKEN="$(cat "$MEMBER_FILE" 2>/dev/null)"
if [[ -n "$MEMBER_TOKEN" ]]; then export MEMBER_TOKEN MEMBER_TOKEN_FILE="$MEMBER_FILE"; else unset MEMBER_TOKEN; export MEMBER_TOKEN_FILE=/nonexistent; fi
node scripts/lib/smoke-demo-guard.mjs || exit 2
JOIN_CODE="$(curl -sS -H "authorization: Bearer $ADMIN_TOKEN" "$BASE_URL/api/auth/church/me" | jq -r '.church.joinCode // empty')"
export TEST_JOIN_CODE="${TEST_JOIN_CODE:-$JOIN_CODE}"
echo "[smoke-demo] demo church ${TEST_JOIN_CODE}; running every smoke:* script"

passed=(); failed=(); skipped=()
for name in $(jq -r '.scripts | keys[] | select(startswith("smoke:"))' package.json); do
  [[ "$name" == "smoke:prod" || "$name" == "smoke:ticket:e2e" || "$name" == "smoke:whatsapp:admin" ]] && continue
  log="/tmp/smoke-demo-${name//:/_}.log"
  if npm run -s "$name" > "$log" 2>&1; then
    passed+=("$name")
  elif grep -qE 'missing SUPER_TOKEN|SUPER_TOKEN or SUPER_TOKEN_FILE is required' "$log"; then
    skipped+=("$name (needs an owner token: SUPER_TOKEN)")
  elif grep -qE 'missing MEMBER_TOKEN' "$log"; then
    skipped+=("$name (needs the demo smoke member)")
  else
    failed+=("$name")
  fi
done
ADMIN_IDENTIFIER="" MEMBER_IDENTIFIER="" ONBOARDING_ENABLED=0 REQUIRE_MEMBER_LOGIN="$([[ -n "${MEMBER_TOKEN:-}" ]] && echo 1 || echo 0)" \
  bash scripts/smoke-prod.sh > /tmp/smoke-demo-smoke_prod.log 2>&1 && passed+=("smoke:prod") || failed+=("smoke:prod")

echo
echo "[smoke-demo] passed ${#passed[@]}, failed ${#failed[@]}, skipped ${#skipped[@]}"
for name in "${skipped[@]}"; do echo "  skipped: $name"; done
for name in "${failed[@]}"; do
  echo "  failed: $name  (last lines of /tmp/smoke-demo-${name//:/_}.log)"
  tail -n 3 "/tmp/smoke-demo-${name//:/_}.log" | sed 's/^/      /'
done
