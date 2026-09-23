#!/usr/bin/env bash
set -euo pipefail

BASE_URL="${BASE_URL:-https://api.churpay.com}"
API_IP="${API_IP:-}"
SMOKE_TIMEOUT_SECONDS="${SMOKE_TIMEOUT_SECONDS:-45}"
SMOKE_HEALTH_RETRIES="${SMOKE_HEALTH_RETRIES:-20}"
SMOKE_HEALTH_RETRY_SECONDS="${SMOKE_HEALTH_RETRY_SECONDS:-2}"

ADMIN_IDENTIFIER="${ADMIN_IDENTIFIER:-}"
ADMIN_PASSWORD="${ADMIN_PASSWORD:-}"
ADMIN_OTP="${ADMIN_OTP:-}"
ADMIN_TOKEN="${ADMIN_TOKEN:-}"

MEMBER_IDENTIFIER="${MEMBER_IDENTIFIER:-}"
MEMBER_PASSWORD="${MEMBER_PASSWORD:-}"
MEMBER_OTP="${MEMBER_OTP:-}"
MEMBER_TOKEN="${MEMBER_TOKEN:-}"
REQUIRE_MEMBER_LOGIN="${REQUIRE_MEMBER_LOGIN:-1}"

ONBOARDING_ENABLED="${ONBOARDING_ENABLED:-1}"
ONBOARDING_CHURCH_NAME="${ONBOARDING_CHURCH_NAME:-Churpay Smoke Church}"
CONTACT_EMAIL_DOMAIN="${CONTACT_EMAIL_DOMAIN:-example.com}"
GIVE_AMOUNT="${GIVE_AMOUNT:-10.00}"
SKIP_PUBLIC_GIVING="${SKIP_PUBLIC_GIVING:-0}"
SKIP_PROVIDER_CHECKOUTS="${SKIP_PROVIDER_CHECKOUTS:-${SKIP_PUBLIC_GIVING}}"

EXPECTED_ADMIN_APP_VERSION="${EXPECTED_ADMIN_APP_VERSION:-}"
EXPECTED_ADMIN_STYLE_VERSION="${EXPECTED_ADMIN_STYLE_VERSION:-}"
EXTERNAL_TARGET_JOIN_CODE="${EXTERNAL_TARGET_JOIN_CODE:-}"
EXTERNAL_CASH_AMOUNT="${EXTERNAL_CASH_AMOUNT:-10.00}"

STEP=0
HTTP_CODE=""
HTTP_BODY=""

require_cmd() {
  if ! command -v "$1" >/dev/null 2>&1; then
    echo "[smoke] missing required command: $1"
    exit 1
  fi
}

pass() {
  STEP=$((STEP + 1))
  printf '[pass %02d] %s\n' "${STEP}" "$1"
}

note() {
  echo "[note] $1"
}

fail() {
  echo "[fail] $1" >&2
  if [[ -n "${2:-}" ]]; then
    echo "[fail] response: ${2}" >&2
  fi
  exit 1
}

section() {
  echo
  echo "== $1 =="
}

snippet() {
  echo "$1" | tr '\n' ' ' | sed 's/[[:space:]]\+/ /g' | cut -c1-420
}

urlencode() {
  jq -rn --arg v "$1" '$v|@uri'
}

json_get() {
  local expr="$1"
  local out rc
  set +e
  out="$(echo "${HTTP_BODY}" | jq -r "${expr}" 2>/dev/null)"
  rc=$?
  set -e
  [[ "${rc}" -eq 0 ]] || fail "failed to parse JSON for jq expression: ${expr}" "$(snippet "${HTTP_BODY}")"
  echo "${out}"
}

assert_code() {
  local expected="$1"
  [[ "${HTTP_CODE}" == "${expected}" ]] || fail "expected HTTP ${expected}, got ${HTTP_CODE}" "$(snippet "${HTTP_BODY}")"
}

assert_code_one_of() {
  local found=0
  local expected
  for expected in "$@"; do
    if [[ "${HTTP_CODE}" == "${expected}" ]]; then
      found=1
      break
    fi
  done
  [[ "${found}" -eq 1 ]] || fail "expected one of HTTP [$*], got ${HTTP_CODE}" "$(snippet "${HTTP_BODY}")"
}

assert_json_expr() {
  local expr="$1"
  assert_response_is_json "json assertion"
  echo "${HTTP_BODY}" | jq -e "${expr}" >/dev/null 2>&1 || fail "json assertion failed: ${expr}" "$(snippet "${HTTP_BODY}")"
}

assert_body_contains() {
  local pattern="$1"
  echo "${HTTP_BODY}" | grep -Eiq "${pattern}" || fail "body assertion failed: ${pattern}" "$(snippet "${HTTP_BODY}")"
}

assert_response_is_json() {
  local context="${1:-response}"
  echo "${HTTP_BODY}" | jq -e . >/dev/null 2>&1 || fail "expected JSON response for ${context}" "$(snippet "${HTTP_BODY}")"
}

wait_for_health() {
  local retries="${1}"
  local sleep_seconds="${2}"
  local i
  for i in $(seq 1 "${retries}"); do
    http_json "GET" "/health"
    if [[ "${HTTP_CODE}" == "200" ]] && echo "${HTTP_BODY}" | jq -e '.ok == true' >/dev/null 2>&1; then
      return 0
    fi
    note "health not ready yet (attempt ${i}/${retries}, http=${HTTP_CODE})"
    sleep "${sleep_seconds}"
  done
  return 1
}

build_curl_base() {
  CURL_BASE=(curl -sS --connect-timeout 15 --max-time "${SMOKE_TIMEOUT_SECONDS}")

  local scheme host authority port
  scheme="$(echo "${BASE_URL}" | sed -E 's#^(https?)://.*#\1#')"
  authority="$(echo "${BASE_URL}" | sed -E 's#^https?://([^/]+).*#\1#')"
  host="${authority%%:*}"
  port="${authority##*:}"
  if [[ "${port}" == "${host}" ]]; then
    if [[ "${scheme}" == "https" ]]; then
      port="443"
    else
      port="80"
    fi
  fi

  if [[ -n "${API_IP}" ]]; then
    CURL_BASE+=(--resolve "${host}:${port}:${API_IP}")
    note "using --resolve ${host}:${port}:${API_IP}"
  fi
}

http_json() {
  local method="$1"
  local path="$2"
  local payload="${3:-}"
  local token="${4:-}"
  local url="${BASE_URL}${path}"
  local out rc
  local args=("${CURL_BASE[@]}" -X "${method}" "${url}" -H "Accept: application/json")

  if [[ -n "${token}" ]]; then
    args+=(-H "Authorization: Bearer ${token}")
  fi
  if [[ -n "${payload}" ]]; then
    args+=(-H "Content-Type: application/json" --data "${payload}")
  fi

  set +e
  out="$("${args[@]}" -w $'\n%{http_code}')"
  rc=$?
  set -e
  [[ "${rc}" -eq 0 ]] || fail "curl failed for ${method} ${path} (rc=${rc})"

  HTTP_CODE="${out##*$'\n'}"
  HTTP_BODY="${out%$'\n'*}"
}

http_form() {
  local method="$1"
  local path="$2"
  local form_payload="$3"
  local token="${4:-}"
  local url="${BASE_URL}${path}"
  local out rc
  local args=("${CURL_BASE[@]}" -X "${method}" "${url}" -H "Accept: application/json" -H "Content-Type: application/x-www-form-urlencoded" --data "${form_payload}")

  if [[ -n "${token}" ]]; then
    args+=(-H "Authorization: Bearer ${token}")
  fi

  set +e
  out="$("${args[@]}" -w $'\n%{http_code}')"
  rc=$?
  set -e
  [[ "${rc}" -eq 0 ]] || fail "curl failed for ${method} ${path} (rc=${rc})"

  HTTP_CODE="${out##*$'\n'}"
  HTTP_BODY="${out%$'\n'*}"
}

http_html() {
  local path="$1"
  local url="${BASE_URL}${path}"
  local out rc
  set +e
  out="$("${CURL_BASE[@]}" "${url}" -w $'\n%{http_code}')"
  rc=$?
  set -e
  [[ "${rc}" -eq 0 ]] || fail "curl failed for GET ${path} (rc=${rc})"
  HTTP_CODE="${out##*$'\n'}"
  HTTP_BODY="${out%$'\n'*}"
}

login_admin() {
  local payload token challenge verify_payload otp
  payload="$(jq -nc --arg identifier "${ADMIN_IDENTIFIER}" --arg password "${ADMIN_PASSWORD}" '{identifier:$identifier,password:$password}')"
  http_json "POST" "/api/auth/login/admin" "${payload}"
  assert_code "200"
  assert_response_is_json "admin login"

  token="$(json_get '.token // empty')"
  challenge="$(json_get '.twoFactor.challengeId // empty')"

  if [[ -z "${token}" && -n "${challenge}" ]]; then
    otp="${ADMIN_OTP}"
    if [[ -z "${otp}" && -t 0 ]]; then
      read -r -p "Admin OTP (6 digits): " otp
    fi
    [[ -n "${otp}" ]] || fail "admin login requires OTP; set ADMIN_OTP and rerun" "$(snippet "${HTTP_BODY}")"
    verify_payload="$(jq -nc --arg challengeId "${challenge}" --arg code "${otp}" '{challengeId:$challengeId,code:$code}')"
    http_json "POST" "/api/auth/login/admin/verify-2fa" "${verify_payload}"
    assert_code "200"
    assert_response_is_json "admin 2FA verify"
    token="$(json_get '.token // empty')"
  fi

  [[ -n "${token}" ]] || fail "admin token missing after login" "$(snippet "${HTTP_BODY}")"
  echo "${token}"
}

login_member() {
  local payload token challenge
  payload="$(jq -nc --arg identifier "${MEMBER_IDENTIFIER}" --arg password "${MEMBER_PASSWORD}" '{identifier:$identifier,password:$password}')"
  http_json "POST" "/api/auth/login/member" "${payload}"
  assert_code "200"
  assert_response_is_json "member login"

  token="$(json_get '.token // empty')"
  challenge="$(json_get '.twoFactor.challengeId // empty')"

  if [[ -z "${token}" && -n "${challenge}" ]]; then
    fail "unexpected two-factor challenge for member login" "$(snippet "${HTTP_BODY}")"
  fi

  [[ -n "${token}" ]] || fail "member token missing after login" "$(snippet "${HTTP_BODY}")"
  echo "${token}"
}

require_cmd curl
require_cmd jq
build_curl_base

if [[ -z "${ADMIN_TOKEN}" ]]; then
  [[ -n "${ADMIN_IDENTIFIER}" ]] || fail "ADMIN_IDENTIFIER is required when ADMIN_TOKEN is not set"
  [[ -n "${ADMIN_PASSWORD}" ]] || fail "ADMIN_PASSWORD is required when ADMIN_TOKEN is not set"
fi
if [[ -z "${MEMBER_TOKEN}" && "${REQUIRE_MEMBER_LOGIN}" == "1" ]]; then
  [[ -n "${MEMBER_IDENTIFIER}" ]] || fail "MEMBER_IDENTIFIER is required when REQUIRE_MEMBER_LOGIN=1"
  [[ -n "${MEMBER_PASSWORD}" ]] || fail "MEMBER_PASSWORD is required when REQUIRE_MEMBER_LOGIN=1"
fi

echo "[smoke] BASE_URL=${BASE_URL}"

section "Health"
wait_for_health "${SMOKE_HEALTH_RETRIES}" "${SMOKE_HEALTH_RETRY_SECONDS}" || fail "health endpoint did not stabilize to 200/ok=true" "$(snippet "${HTTP_BODY}")"
pass "health endpoint is up"

section "Onboarding"
if [[ "${ONBOARDING_ENABLED}" == "1" ]]; then
  SMOKE_RANDOM="$(date -u +%Y%m%d%H%M%S)${RANDOM}"
  ONBOARD_NAME="${ONBOARDING_CHURCH_NAME} ${SMOKE_RANDOM}"
  ONBOARD_PHONE="07${SMOKE_RANDOM: -8}"
  ONBOARD_EMAIL="smoke+${SMOKE_RANDOM}@${CONTACT_EMAIL_DOMAIN}"
  ONBOARD_PASSWORD="Smoke@${SMOKE_RANDOM}"
  CIPC_DATA_URI='data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR4nGNgYAAAAAMAASsJTYQAAAAASUVORK5CYII='

  http_json "GET" "/api/public/church-onboarding/join-code-suggestion?churchName=$(urlencode "${ONBOARD_NAME}")"
  assert_code "200"
  assert_json_expr '.data.suggestedJoinCode | length > 2'
  REQUESTED_JOIN_CODE="$(json_get '.data.suggestedJoinCode')"

  ONBOARD_PAYLOAD="$(jq -nc \
    --arg churchName "${ONBOARD_NAME}" \
    --arg requestedJoinCode "${REQUESTED_JOIN_CODE}" \
    --arg adminFullName "Smoke Admin ${SMOKE_RANDOM}" \
    --arg adminPhone "${ONBOARD_PHONE}" \
    --arg adminEmail "${ONBOARD_EMAIL}" \
    --arg adminPassword "${ONBOARD_PASSWORD}" \
    --arg cipcDocument "${CIPC_DATA_URI}" \
    --arg churchLogoDocument "${CIPC_DATA_URI}" \
    --arg representativeIdDocument "${CIPC_DATA_URI}" \
    --arg proofOfAddressDocument "${CIPC_DATA_URI}" \
    '{
      churchName:$churchName,
      churchAddressLine1:"12 Smoke Test Road",
      churchCity:"Johannesburg",
      churchProvince:"Gauteng",
      churchPostalCode:"2001",
      churchCountry:"South Africa",
      churchContactName:"Smoke Church Office",
      churchContactPhone:$adminPhone,
      churchContactEmail:$adminEmail,
      pastorFullName:"Smoke Pastor",
      pastorPhone:$adminPhone,
      pastorEmail:$adminEmail,
      requestedJoinCode:$requestedJoinCode,
      adminFullName:$adminFullName,
      adminPhone:$adminPhone,
      adminEmail:$adminEmail,
      adminEmailConfirm:$adminEmail,
      adminPassword:$adminPassword,
      adminPasswordConfirm:$adminPassword,
      churchSizeCategory:"0_99",
      serviceSchedule:[{dayOfWeek:0,startTime:"09:00",serviceName:"Sunday service"}],
      cipcDocument:$cipcDocument,
      churchLogoDocument:$churchLogoDocument,
      representativeIdDocument:$representativeIdDocument,
      proofOfAddressDocument:$proofOfAddressDocument,
      representativeAuthorityType:"listed_on_registration",
      representativeAuthorityConfirmed:true,
      activatePayments:false,
      acceptTerms:true,
      acceptCookies:true
    }')"

  http_json "POST" "/api/public/church-onboarding" "${ONBOARD_PAYLOAD}"
  assert_code "201"
  assert_json_expr '.data.id | length > 10'
  ONBOARD_REQUEST_ID="$(json_get '.data.id')"

  http_json "GET" "/api/public/church-onboarding/${ONBOARD_REQUEST_ID}"
  assert_code "200"
  assert_json_expr '.data.id == "'"${ONBOARD_REQUEST_ID}"'"'
  assert_json_expr '.data.requestedJoinCode | length > 2'
  pass "onboarding submit + fetch"
else
  note "ONBOARDING_ENABLED=0, skipping onboarding checks"
fi

section "Auth"
if [[ -z "${ADMIN_TOKEN}" ]]; then
  ADMIN_TOKEN="$(login_admin)"
fi
http_json "GET" "/api/auth/me" "" "${ADMIN_TOKEN}"
assert_code "200"
assert_json_expr '.profile.role | ascii_downcase | IN("admin","super")'
assert_json_expr '.profile.churchId != null'
assert_json_expr '.profile.churchId | tostring | length > 10'
ADMIN_CHURCH_ID="$(json_get '.profile.churchId')"
pass "admin login + auth/me"

if [[ -z "${MEMBER_TOKEN}" && -n "${MEMBER_IDENTIFIER}" && -n "${MEMBER_PASSWORD}" ]]; then
  MEMBER_TOKEN="$(login_member)"
fi

if [[ -n "${MEMBER_TOKEN}" ]]; then
  http_json "GET" "/api/auth/me" "" "${MEMBER_TOKEN}"
  assert_code "200"
  assert_json_expr '.profile.id | length > 10'
  assert_json_expr '.profile.churchId != null'
  assert_json_expr '.profile.churchId | tostring | length > 10'
  MEMBER_PROFILE_ID="$(json_get '.profile.id // empty')"
  MEMBER_CHURCH_ID="$(json_get '.profile.churchId')"
  [[ "${MEMBER_CHURCH_ID}" == "${ADMIN_CHURCH_ID}" ]] || \
    fail "member account churchId (${MEMBER_CHURCH_ID}) does not match admin churchId (${ADMIN_CHURCH_ID})"
  pass "member login + auth/me"
elif [[ "${REQUIRE_MEMBER_LOGIN}" == "1" ]]; then
  fail "member login not available; set MEMBER_TOKEN or MEMBER_IDENTIFIER/MEMBER_PASSWORD"
else
  MEMBER_PROFILE_ID=""
  note "member login skipped (REQUIRE_MEMBER_LOGIN=0)"
fi

STATUS_TOKEN="${MEMBER_TOKEN:-${ADMIN_TOKEN}}"

# smoke runs create test records: only in the demo church (scripts/lib/smoke-demo-guard.mjs; SMOKE_ALLOW_REAL_CHURCH=1 overrides)
BASE_URL="${BASE_URL}" ADMIN_TOKEN="${ADMIN_TOKEN}" MEMBER_TOKEN="${MEMBER_TOKEN:-}" node "$(dirname "${BASH_SOURCE[0]}")/lib/smoke-demo-guard.mjs" || fail "smoke:prod: refusing to run outside the demo church"

section "Giving"
http_json "GET" "/api/auth/church/me" "" "${ADMIN_TOKEN}"
assert_code "200"
assert_json_expr '.church.joinCode | length > 2'
GIVE_JOIN_CODE="$(json_get '.church.joinCode')"
GIVE_CHURCH_IS_DEMO="$(json_get '.church.isDemo // false')"

http_json "GET" "/api/public/give/context?joinCode=$(urlencode "${GIVE_JOIN_CODE}")"
assert_code "200"
assert_json_expr '.data.fund.code | length > 0'
GIVE_FUND_CODE="$(json_get '.data.fund.code')"

if [[ "${SKIP_PUBLIC_GIVING}" == "1" || "${SKIP_PROVIDER_CHECKOUTS}" == "1" ]]; then
  note "skipping provider-backed public giving payment intent"
else
  GIVE_PHONE="07$(date -u +%S%M%H)$(printf '%02d' $((RANDOM % 90 + 10)))"
  GIVE_EMAIL="smoke-give+$(date -u +%s)@${CONTACT_EMAIL_DOMAIN}"
  GIVE_PAYLOAD="$(jq -nc \
    --arg joinCode "${GIVE_JOIN_CODE}" \
    --arg fundCode "${GIVE_FUND_CODE}" \
    --arg payerName "Smoke Giver" \
    --arg payerPhone "${GIVE_PHONE}" \
    --arg payerEmail "${GIVE_EMAIL}" \
    --arg amount "${GIVE_AMOUNT}" \
    '{
      joinCode:$joinCode,
      fundCode:$fundCode,
      payerName:$payerName,
      payerPhone:$payerPhone,
      payerEmail:$payerEmail,
      amount:($amount|tonumber)
    }')"

  http_json "POST" "/api/public/give/payment-intents" "${GIVE_PAYLOAD}"
  if [[ "${GIVE_CHURCH_IS_DEMO}" == "true" && "$(json_get '.code // empty')" == "PAYSTACK_NOT_CONNECTED" ]]; then
    # the demo church is kept off Paystack on purpose (paystack-church.js): giving must be refused cleanly, not taken
    assert_code "503"
    note "demo church has no Paystack on purpose; public giving is refused cleanly"
  else
    assert_code "201"
    assert_json_expr '.data.paymentIntentId | length > 10'
    assert_json_expr '.data.checkoutUrl | startswith("http")'
  fi
fi

http_json "GET" "/api/churches/me/transactions?limit=3" "" "${ADMIN_TOKEN}"
assert_code "200"
assert_json_expr '.transactions | type == "array"'
if [[ "${SKIP_PUBLIC_GIVING}" == "1" ]]; then
  pass "public giving context + church transactions visibility"
else
  pass "public giving intent + church transactions visibility"
fi

section "External Cash Giving (optional)"
if [[ -n "${EXTERNAL_TARGET_JOIN_CODE}" ]]; then
  [[ -n "${MEMBER_TOKEN}" ]] || fail "MEMBER_TOKEN is required for external cash giving smoke"
  TARGET_JOIN_CODE="$(echo "${EXTERNAL_TARGET_JOIN_CODE}" | tr '[:lower:]' '[:upper:]' | xargs)"
  [[ -n "${TARGET_JOIN_CODE}" ]] || fail "EXTERNAL_TARGET_JOIN_CODE is empty after normalization"

  if [[ "${TARGET_JOIN_CODE}" == "$(echo "${GIVE_JOIN_CODE}" | tr '[:lower:]' '[:upper:]')" ]]; then
    fail "EXTERNAL_TARGET_JOIN_CODE must point to a different church than the member church"
  fi

  http_json "GET" "/api/public/give/context?joinCode=$(urlencode "${TARGET_JOIN_CODE}")"
  assert_code "200"
  assert_json_expr '.data.church.joinCode | ascii_upcase == "'"${TARGET_JOIN_CODE}"'"'
  assert_json_expr '.data.fund.code | length > 0'
  EXTERNAL_FUND_CODE="$(json_get '.data.fund.code')"

  EXTERNAL_CASH_PAYLOAD="$(jq -nc \
    --arg joinCode "${TARGET_JOIN_CODE}" \
    --arg fundCode "${EXTERNAL_FUND_CODE}" \
    --arg amount "${EXTERNAL_CASH_AMOUNT}" \
    '{joinCode:$joinCode,fundCode:$fundCode,amount:($amount|tonumber),flow:"prepared",notes:"smoke external cash giving"}')"
  http_json "POST" "/api/external-giving/cash-givings" "${EXTERNAL_CASH_PAYLOAD}" "${MEMBER_TOKEN}"
  assert_code "201"
  assert_json_expr '.source == "EXTERNAL_GIVE"'
  assert_json_expr '.method == "CASH"'
  assert_json_expr '.church.joinCode | ascii_upcase == "'"${TARGET_JOIN_CODE}"'"'
  pass "external cash giving records successfully"
else
  note "EXTERNAL_TARGET_JOIN_CODE not set; skipping external cash giving smoke"
fi

section "ITN"
http_json "GET" "/webhooks/payfast/itn"
if [[ "${HTTP_CODE}" == "410" ]]; then
  assert_body_contains "retired"

  http_json "GET" "/webhooks/payfast/subscription"
  assert_code "410"
  assert_body_contains "retired"

  http_form "POST" "/webhooks/payfast/itn" "m_payment_id=SMOKE-$(date -u +%s)&payment_status=COMPLETE"
  assert_code "410"
  assert_body_contains "retired"

  http_form "POST" "/webhooks/payfast/subscription" "m_payment_id=SMOKE-$(date -u +%s)&payment_status=COMPLETE"
  assert_code "410"
  assert_body_contains "retired"
  pass "retired PayFast ITN routes reject traffic"
else
  assert_code "200"
  assert_json_expr '.ok == true'

  http_json "GET" "/webhooks/payfast/subscription"
  assert_code "200"
  assert_json_expr '.ok == true'

  http_form "POST" "/webhooks/payfast/itn" "m_payment_id=SMOKE-$(date -u +%s)&payment_status=COMPLETE"
  assert_code_one_of "400" "401" "403"

  http_form "POST" "/webhooks/payfast/subscription" "m_payment_id=SMOKE-$(date -u +%s)&payment_status=COMPLETE"
  assert_code_one_of "400" "401" "403"
  pass "ITN routes reachable and validating payloads"
fi

section "Growth Gating (hasAccess)"
if [[ "${SKIP_PROVIDER_CHECKOUTS}" == "1" ]]; then
  note "SKIP_PROVIDER_CHECKOUTS=1, skipping provider-backed subscription checkout request"
else
  http_json "POST" "/api/admin/church-operations/subscription/request" "{}" "${ADMIN_TOKEN}"
  assert_code "200"
  assert_json_expr '.subscription.hasAccess == true'
fi

http_json "GET" "/api/admin/church-operations/subscription" "" "${ADMIN_TOKEN}"
assert_code "200"
assert_json_expr '.hasAccess == true'

http_json "GET" "/api/church-life/status" "" "${STATUS_TOKEN}"
assert_code "200"
assert_json_expr '.active == true'
assert_json_expr '.subscription.hasAccess == true'
if [[ "${SKIP_PROVIDER_CHECKOUTS}" == "1" ]]; then
  pass "subscription status gating is active"
else
  pass "subscription request + status gating is active"
fi

section "Church Life Endpoints"
for path in \
  "/api/admin/church-life/services?limit=5" \
  "/api/admin/church-life/followups?limit=5" \
  "/api/admin/church-life/check-ins/live?limit=5" \
  "/api/admin/church-life/member-profiles?limit=5"
do
  http_json "GET" "${path}" "" "${ADMIN_TOKEN}"
  assert_code "200"
done

http_json "GET" "/api/church-life/services?limit=5" "" "${STATUS_TOKEN}"
assert_code "200"
assert_json_expr '.services | type == "array"'
pass "church life admin/member endpoints"

section "Volunteer Governance & Rotas"
http_json "GET" "/api/admin/church-life/ministries?includeInactive=1&limit=50" "" "${ADMIN_TOKEN}"
assert_code "200"
assert_json_expr '.ministries | type == "array"'
MINISTRY_ID="$(json_get '.ministries[0].id // empty')"

if [[ -z "${MINISTRY_ID}" ]]; then
  MINISTRY_NAME="Smoke Ministry $(date -u +%Y%m%d%H%M%S)"
  MINISTRY_CODE="SMK$((RANDOM % 900 + 100))"
  MINISTRY_PAYLOAD="$(jq -nc --arg name "${MINISTRY_NAME}" --arg code "${MINISTRY_CODE}" \
    '{name:$name,code:$code,description:"smoke ministry",active:true}')"
  http_json "POST" "/api/admin/church-life/ministries" "${MINISTRY_PAYLOAD}" "${ADMIN_TOKEN}"
  assert_code "201"
  MINISTRY_ID="$(json_get '.ministry.id // empty')"
fi
[[ -n "${MINISTRY_ID}" ]] || fail "unable to resolve a ministry for volunteer governance smoke"

http_json "GET" "/api/admin/church-life/ministry-roles?includeInactive=1&limit=50&ministryId=$(urlencode "${MINISTRY_ID}")" "" "${ADMIN_TOKEN}"
assert_code "200"
assert_json_expr '.ministryRoles | type == "array"'
MINISTRY_ROLE_ID="$(json_get '.ministryRoles[0].id // empty')"

if [[ -z "${MINISTRY_ROLE_ID}" ]]; then
  MINISTRY_ROLE_PAYLOAD="$(jq -nc --arg ministryId "${MINISTRY_ID}" \
    '{ministryId:$ministryId,roleName:"Smoke Role",defaultTermMonths:12,responsibilitiesTemplate:["Smoke duty"],active:true}')"
  http_json "POST" "/api/admin/church-life/ministry-roles" "${MINISTRY_ROLE_PAYLOAD}" "${ADMIN_TOKEN}"
  assert_code "201"
  MINISTRY_ROLE_ID="$(json_get '.ministryRole.id // empty')"
fi
[[ -n "${MINISTRY_ROLE_ID}" ]] || fail "unable to resolve a ministry role for volunteer governance smoke"

if [[ -n "${MEMBER_TOKEN}" && -n "${MEMBER_PROFILE_ID:-}" ]]; then
  http_json "GET" "/api/admin/church-life/volunteer-terms?limit=60&memberPk=$(urlencode "${MEMBER_PROFILE_ID}")&ministryRoleId=$(urlencode "${MINISTRY_ROLE_ID}")" "" "${ADMIN_TOKEN}"
  assert_code "200"
  assert_json_expr '.volunteerTerms | type == "array"'
  VOLUNTEER_TERM_ID="$(json_get '.volunteerTerms[0].id // empty')"

  if [[ -z "${VOLUNTEER_TERM_ID}" ]]; then
    TERM_START_DATE="$(date -u '+%Y-%m-%d')"
    VOLUNTEER_TERM_PAYLOAD="$(jq -nc \
      --arg memberPk "${MEMBER_PROFILE_ID}" \
      --arg ministryRoleId "${MINISTRY_ROLE_ID}" \
      --arg startDate "${TERM_START_DATE}" \
      '{memberPk:$memberPk,ministryRoleId:$ministryRoleId,startDate:$startDate,termLengthMonths:12,status:"ACTIVE"}')"
    http_json "POST" "/api/admin/church-life/volunteer-terms" "${VOLUNTEER_TERM_PAYLOAD}" "${ADMIN_TOKEN}"
    assert_code "201"
    VOLUNTEER_TERM_ID="$(json_get '.volunteerTerm.id // empty')"
  fi
  [[ -n "${VOLUNTEER_TERM_ID}" ]] || fail "unable to resolve a volunteer term for smoke checks"

  SCHEDULE_DATE="$(date -u -d '+3 day' '+%Y-%m-%d' 2>/dev/null || date -u -v+3d '+%Y-%m-%d')"
  http_json "GET" "/api/admin/church-life/schedules?limit=50&status=DRAFT&ministryId=$(urlencode "${MINISTRY_ID}")" "" "${ADMIN_TOKEN}"
  assert_code "200"
  assert_json_expr '.schedules | type == "array"'
  SCHEDULE_ID="$(json_get '.schedules[0].id // empty')"

  if [[ -z "${SCHEDULE_ID}" ]]; then
    SCHEDULE_PAYLOAD="$(jq -nc \
      --arg ministryId "${MINISTRY_ID}" \
      --arg scheduleDate "${SCHEDULE_DATE}" \
      '{ministryId:$ministryId,scheduleDate:$scheduleDate,title:"Smoke Volunteer Rota",status:"DRAFT",notes:"smoke schedule"}')"
    http_json "POST" "/api/admin/church-life/schedules" "${SCHEDULE_PAYLOAD}" "${ADMIN_TOKEN}"
    assert_code "201"
    SCHEDULE_ID="$(json_get '.schedule.id // empty')"
  fi
  [[ -n "${SCHEDULE_ID}" ]] || fail "unable to resolve a ministry schedule for smoke checks"

  SCHEDULE_ASSIGNMENT_PAYLOAD="$(jq -nc \
    --arg memberPk "${MEMBER_PROFILE_ID}" \
    --arg ministryRoleId "${MINISTRY_ROLE_ID}" \
    '{assignments:[{memberPk:$memberPk,ministryRoleId:$ministryRoleId,status:"ASSIGNED",notes:"smoke assignment"}]}')"
  http_json "POST" "/api/admin/church-life/schedules/${SCHEDULE_ID}/assignments" "${SCHEDULE_ASSIGNMENT_PAYLOAD}" "${ADMIN_TOKEN}"
  assert_code "200"
  assert_json_expr '.assignments | type == "array"'
  assert_json_expr '.assignments | map(.memberPk) | index("'"${MEMBER_PROFILE_ID}"'") != null'

  http_json "GET" "/api/church-life/volunteer-terms?limit=20" "" "${MEMBER_TOKEN}"
  assert_code "200"
  assert_json_expr '.volunteerTerms | type == "array"'
  assert_json_expr '.member.memberPk != null'

  http_json "GET" "/api/church-life/volunteer-schedules?limit=20" "" "${MEMBER_TOKEN}"
  assert_code "200"
  assert_json_expr '.schedules | type == "array"'
else
  note "member token unavailable; validating admin volunteer attention only"
  http_json "GET" "/api/admin/church-life/volunteer-terms/attention?days=30" "" "${ADMIN_TOKEN}"
  assert_code "200"
  assert_json_expr '.summary.openTerms >= 0'
fi
pass "volunteer governance + rotas endpoints"

section "Small Groups (meetings/attendance)"
http_json "GET" "/api/admin/church-life/groups?includeInactive=1&limit=50" "" "${ADMIN_TOKEN}"
assert_code "200"
assert_json_expr '.groups | type == "array"'
GROUP_ID="$(json_get '.groups[0].id // empty')"

if [[ -z "${GROUP_ID}" ]]; then
  GROUP_NAME="Smoke Group $(date -u +%Y%m%d%H%M%S)"
  GROUP_PAYLOAD="$(jq -nc --arg name "${GROUP_NAME}" '{name:$name,groupType:"SMALL_GROUP",active:true}')"
  http_json "POST" "/api/admin/church-life/groups" "${GROUP_PAYLOAD}" "${ADMIN_TOKEN}"
  assert_code "201"
  GROUP_ID="$(json_get '.group.id // empty')"
fi
[[ -n "${GROUP_ID}" ]] || fail "unable to resolve a group for small groups smoke"

if [[ -n "${MEMBER_TOKEN}" && -n "${MEMBER_PROFILE_ID:-}" ]]; then
  GROUP_MEMBERS_PAYLOAD="$(jq -nc --arg memberPk "${MEMBER_PROFILE_ID}" '{members:[{memberPk:$memberPk,memberRole:"MEMBER",active:true}]}')"
  http_json "PUT" "/api/admin/church-life/groups/${GROUP_ID}/members" "${GROUP_MEMBERS_PAYLOAD}" "${ADMIN_TOKEN}"
  assert_code "200"
  assert_json_expr '.ok == true'
  assert_json_expr '.saved >= 1'

  GROUP_MEETING_DATE="$(date -u -d '+2 day' '+%Y-%m-%d' 2>/dev/null || date -u -v+2d '+%Y-%m-%d')"
  GROUP_MEETING_PAYLOAD="$(jq -nc --arg meetingDate "${GROUP_MEETING_DATE}" '{meetingDate:$meetingDate,status:"SCHEDULED",location:"Smoke Meeting"}')"
  http_json "POST" "/api/admin/church-life/groups/${GROUP_ID}/meetings" "${GROUP_MEETING_PAYLOAD}" "${ADMIN_TOKEN}"
  assert_code "201"
  GROUP_MEETING_ID="$(json_get '.meeting.id // empty')"
  [[ -n "${GROUP_MEETING_ID}" ]] || fail "failed to create group meeting"

  GROUP_ATTENDANCE_PAYLOAD="$(jq -nc --arg memberPk "${MEMBER_PROFILE_ID}" '{attendance:[{memberPk:$memberPk,status:"PRESENT",notes:"smoke groups attendance"}]}')"
  http_json "PUT" "/api/admin/church-life/groups/${GROUP_ID}/meetings/${GROUP_MEETING_ID}/attendance" "${GROUP_ATTENDANCE_PAYLOAD}" "${ADMIN_TOKEN}"
  assert_code "200"
  assert_json_expr '.ok == true'
  assert_json_expr '.summary.total >= 1'
  assert_json_expr '.summary.present >= 1'

  http_json "GET" "/api/church-life/groups?limit=20" "" "${MEMBER_TOKEN}"
  assert_code "200"
  assert_json_expr '.groups | type == "array"'
  assert_json_expr '.groups | map(.id) | index("'"${GROUP_ID}"'") != null'

  http_json "GET" "/api/church-life/groups/${GROUP_ID}/meetings?limit=20" "" "${MEMBER_TOKEN}"
  assert_code "200"
  assert_json_expr '.meetings | type == "array"'
else
  note "member token unavailable; validating admin group meetings listing only"
  http_json "GET" "/api/admin/church-life/groups/${GROUP_ID}/meetings?limit=20" "" "${ADMIN_TOKEN}"
  assert_code "200"
  assert_json_expr '.meetings | type == "array"'
fi
pass "small groups meetings + attendance endpoints"

section "Broadcasts (templates/audiences)"
for path in \
  "/api/admin/church-life/broadcast-templates?includeInactive=0&limit=300" \
  "/api/admin/church-life/broadcast-audiences?includeInactive=0&limit=300" \
  "/api/admin/church-life/broadcast-segments" \
  "/api/admin/church-life/broadcast-audience?segmentKey=ALL_MEMBERS&limit=20"
do
  http_json "GET" "${path}" "" "${ADMIN_TOKEN}"
  assert_code "200"
done
pass "broadcast templates/audiences/segments endpoints"

section "Admin UI Cache-Bust Deploy"
http_html "/admin/"
assert_code "200"
ADMIN_APP_ASSET="$(echo "${HTTP_BODY}" | grep -Eo '/admin/app\.js\?v=[0-9A-Za-z._-]+' | head -n1 || true)"
ADMIN_STYLE_ASSET="$(echo "${HTTP_BODY}" | grep -Eo '/admin/styles\.css\?v=[0-9A-Za-z._-]+' | head -n1 || true)"

[[ -n "${ADMIN_APP_ASSET}" ]] || fail "admin app.js cache-bust token not found in /admin/"
[[ -n "${ADMIN_STYLE_ASSET}" ]] || fail "admin styles.css cache-bust token not found in /admin/"

if [[ -n "${EXPECTED_ADMIN_APP_VERSION}" ]]; then
  [[ "${ADMIN_APP_ASSET}" == *"?v=${EXPECTED_ADMIN_APP_VERSION}" ]] || \
    fail "admin app.js version mismatch (expected ${EXPECTED_ADMIN_APP_VERSION}, got ${ADMIN_APP_ASSET})"
fi
if [[ -n "${EXPECTED_ADMIN_STYLE_VERSION}" ]]; then
  [[ "${ADMIN_STYLE_ASSET}" == *"?v=${EXPECTED_ADMIN_STYLE_VERSION}" ]] || \
    fail "admin styles.css version mismatch (expected ${EXPECTED_ADMIN_STYLE_VERSION}, got ${ADMIN_STYLE_ASSET})"
fi

http_html "${ADMIN_APP_ASSET}"
assert_code "200"
http_html "${ADMIN_STYLE_ASSET}"
assert_code "200"
pass "admin cache-busted assets are referenced and downloadable"

echo
echo "[smoke] COMPLETE: all required end-to-end checks passed"
