#!/usr/bin/env bash
set -euo pipefail

BASE="${BASE:-https://api.churpay.com}"
TOKEN="${TOKEN:-${ADMIN_TOKEN:-}}"
TOKEN_FILE="${TOKEN_FILE:-/root/.admin_token}"
DATABASE_URL="${DATABASE_URL:-}"
PRICE="${PRICE:-99}"
WAIT_SECONDS="${WAIT_SECONDS:-300}"
POLL_SECONDS="${POLL_SECONDS:-5}"
REGISTER_AFTER_PAID="${REGISTER_AFTER_PAID:-1}"
TITLE_PREFIX="${TITLE_PREFIX:-Pilot Ticket}"

EVENT_ID=""
PI=""
MP=""
CHECKOUT_URL=""

require_cmd() {
  command -v "$1" >/dev/null 2>&1 || {
    echo "[fail] missing command: $1" >&2
    exit 1
  }
}

note() {
  echo "[note] $1"
}

pass() {
  echo "[pass] $1"
}

fail() {
  echo "[fail] $1" >&2
  exit 1
}

cleanup() {
  if [[ -z "${EVENT_ID}" ]]; then
    return
  fi
  note "event_id=${EVENT_ID}"
  if [[ -n "${PI}" ]]; then
    note "payment_intent_id=${PI}"
  fi
}
trap cleanup EXIT

require_cmd curl
require_cmd jq

if [[ -z "${TOKEN}" && -f "${TOKEN_FILE}" ]]; then
  TOKEN="$(tr -d '\r\n' <"${TOKEN_FILE}")"
fi
[[ -n "${TOKEN}" ]] || fail "missing admin token (set TOKEN/ADMIN_TOKEN or ${TOKEN_FILE})"
# smoke runs create test records: only in the demo church (scripts/lib/smoke-demo-guard.mjs; SMOKE_ALLOW_REAL_CHURCH=1 overrides)
BASE_URL="${BASE}" ADMIN_TOKEN="${TOKEN}" MEMBER_TOKEN="" node "$(dirname "${BASH_SOURCE[0]}")/lib/smoke-demo-guard.mjs" || fail "smoke:ticket:e2e: refusing to run outside the demo church"

if [[ -z "${DATABASE_URL}" && -f /etc/churpay/churpay-api.env ]]; then
  DATABASE_URL="$(sed -n 's/^DATABASE_URL=//p' /etc/churpay/churpay-api.env | head -n1)"
fi

ME_JSON="$(curl -sS "${BASE}/api/auth/me" -H "Authorization: Bearer ${TOKEN}")"
echo "${ME_JSON}" | jq -e '.profile.id and .profile.churchId' >/dev/null || fail "token invalid; refresh /root/.admin_token"
pass "token valid"

START_AT="$(date -u -d '+2 day 09:00' '+%Y-%m-%dT%H:%M:%SZ')"
END_AT="$(date -u -d '+2 day 11:00' '+%Y-%m-%dT%H:%M:%SZ')"
TITLE="${TITLE_PREFIX} $(date -u +%H%M%S)"

EVENT_JSON="$(curl -sS -X POST "${BASE}/api/admin/church-life/events" \
  -H "Authorization: Bearer ${TOKEN}" \
  -H "Content-Type: application/json" \
  -d "{\"title\":\"${TITLE}\",\"startsAt\":\"${START_AT}\",\"endsAt\":\"${END_AT}\",\"venue\":\"Main Auditorium\",\"description\":\"Ticket flow smoke test\",\"status\":\"PUBLISHED\",\"isTicketed\":true,\"price\":${PRICE},\"notifyOnPublish\":false}")"
EVENT_ID="$(echo "${EVENT_JSON}" | jq -r '.event.id // empty')"
[[ -n "${EVENT_ID}" ]] || {
  echo "${EVENT_JSON}" | jq .
  fail "failed to create ticketed event"
}
pass "created event ${EVENT_ID}"

CHECKOUT_JSON="$(curl -sS -X POST "${BASE}/api/church-life/events/${EVENT_ID}/ticket-checkout" \
  -H "Authorization: Bearer ${TOKEN}" \
  -H "Content-Type: application/json" \
  -d '{"quantity":1}')"

echo "${CHECKOUT_JSON}" | jq '{ok,error,paymentIntentId,mPaymentId,source,hasCheckoutUrl:(.checkoutUrl!=null)}'
PI="$(echo "${CHECKOUT_JSON}" | jq -r '.paymentIntentId // empty')"
MP="$(echo "${CHECKOUT_JSON}" | jq -r '.mPaymentId // empty')"
CHECKOUT_URL="$(echo "${CHECKOUT_JSON}" | jq -r '.checkoutUrl // empty')"
[[ -n "${PI}" ]] || fail "checkout did not return paymentIntentId"
[[ -n "${CHECKOUT_URL}" ]] || fail "checkout did not return checkoutUrl"
pass "checkout created payment intent ${PI}"

echo
echo "Open and complete payment:"
echo "${CHECKOUT_URL}"
echo

ATTEMPTS=$(( WAIT_SECONDS / POLL_SECONDS ))
if (( ATTEMPTS < 1 )); then ATTEMPTS=1; fi

STATUS="UNKNOWN"
for ((i=1; i<=ATTEMPTS; i++)); do
  STATUS="$(curl -sS "${BASE}/api/payment-intents/${PI}" -H "Authorization: Bearer ${TOKEN}" | jq -r '.status // "UNKNOWN"')"
  echo "[poll ${i}/${ATTEMPTS}] status=${STATUS}"
  if [[ "${STATUS}" == "PAID" ]]; then
    break
  fi
  sleep "${POLL_SECONDS}"
done

if [[ "${STATUS}" != "PAID" ]]; then
  note "intent still not paid. confirm PayFast return+ITN delivery, then rerun polling:"
  echo "curl -sS \"${BASE}/api/payment-intents/${PI}\" -H \"Authorization: Bearer \$TOKEN\" | jq '{id,status,provider_intent_ref,provider_payment_id,updated_at}'"
  if [[ -n "${DATABASE_URL}" ]] && command -v psql >/dev/null 2>&1; then
    echo
    echo "== webhook inbox rows for this checkout =="
    psql "${DATABASE_URL}" -P pager=off -c "
    select
      id,
      status,
      attempt_count,
      provider_event_id,
      endpoint,
      created_at,
      updated_at,
      left(coalesce(last_error, ''), 200) as last_error
    from webhook_inbox
    where provider='payfast'
      and (
        coalesce(raw_body, '') like '%m_payment_id=${MP}%'
        or coalesce(normalized_event_json->>'providerIntentRef','')='${MP}'
      )
    order by created_at desc;
    "
  fi
else
  pass "intent marked PAID"
fi

if [[ "${REGISTER_AFTER_PAID}" == "1" && "${STATUS}" == "PAID" ]]; then
  REGISTER_RESP="$(curl -sS -X POST "${BASE}/api/church-life/events/${EVENT_ID}/register" \
    -H "Authorization: Bearer ${TOKEN}" \
    -H "Content-Type: application/json" \
    -d "{\"ticketPaymentIntentId\":\"${PI}\"}")"
  echo "${REGISTER_RESP}" | jq '{ok,idempotent,error,registrationId:(.registration.id // null),registrationStatus:(.registration.status // null)}'
fi

if [[ -n "${DATABASE_URL}" ]] && command -v psql >/dev/null 2>&1; then
  echo
  echo "== DB verification =="
  psql "${DATABASE_URL}" -P pager=off -c "
  select id,status,source,provider_intent_ref,provider_payment_id,updated_at
  from payment_intents
  where id='${PI}'::uuid;
  "
  psql "${DATABASE_URL}" -P pager=off -c "
  select provider,type,status,intent_id,provider_event_id,created_at
  from payment_events
  where intent_id='${PI}'::uuid
  order by created_at desc;
  "
fi

echo
pass "ticket e2e smoke completed"
