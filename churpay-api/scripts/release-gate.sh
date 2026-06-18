#!/usr/bin/env bash
set -euo pipefail

# Release gate for production onboarding readiness.
# Modes:
#   core   (default): fast health/smoke gate, onboarding disabled, member login optional.
#   strict: full pre-onboarding gate, onboarding enabled, member login required.
# Token handling:
#   1) uses valid ADMIN_TOKEN/MEMBER_TOKEN if supplied
#   2) falls back to ADMIN_TOKEN_FILE/MEMBER_TOKEN_FILE
#   3) if still missing/invalid, logs in with credentials and refreshes token files

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT_DIR}"

BASE_URL="${BASE_URL:-https://api.churpay.com}"
MODE="${GATE_MODE:-core}"

RUN_TICKET_E2E="${RUN_TICKET_E2E:-0}"
ADMIN_TOKEN_FILE="${ADMIN_TOKEN_FILE:-/root/.admin_token}"
MEMBER_TOKEN_FILE="${MEMBER_TOKEN_FILE:-/root/.member_token}"

step=0
pass() { step=$((step + 1)); echo "[gate pass ${step}] $1"; }
fail() { echo "[gate fail] $1" >&2; exit 1; }
note() { echo "[gate note] $1"; }

usage() {
  cat <<'EOF'
Usage:
  bash scripts/release-gate.sh [--mode core|strict] [--run-ticket-e2e] [--help]

Modes:
  core   Default fast gate. ONBOARDING_ENABLED=0, REQUIRE_MEMBER_LOGIN=0.
  strict Full pre-onboarding gate. ONBOARDING_ENABLED=1, REQUIRE_MEMBER_LOGIN=1.

Environment:
  BASE_URL                API base URL (default: https://api.churpay.com)
  ADMIN_TOKEN             Optional pre-generated admin token
  MEMBER_TOKEN            Optional pre-generated member token
  ADMIN_IDENTIFIER        Required only when admin token cannot be resolved
  ADMIN_PASSWORD          Required only when admin token cannot be resolved
  ADMIN_OTP               Optional admin OTP for 2FA login challenge
  MEMBER_IDENTIFIER       Required only when REQUIRE_MEMBER_LOGIN=1 and member token cannot be resolved
  MEMBER_PASSWORD         Required only when REQUIRE_MEMBER_LOGIN=1 and member token cannot be resolved
  MEMBER_OTP              Optional member OTP for 2FA login challenge
  ADMIN_TOKEN_FILE        Token file fallback/refresh path (default: /root/.admin_token)
  MEMBER_TOKEN_FILE       Token file fallback/refresh path (default: /root/.member_token)
  RUN_TICKET_E2E          1 to run manual PayFast ticket e2e

Optional overrides:
  ONBOARDING_ENABLED      Override mode default (0|1)
  REQUIRE_MEMBER_LOGIN    Override mode default (0|1)
  SKIP_PUBLIC_GIVING      1 to skip only provider-backed public giving intent
  SKIP_PROVIDER_CHECKOUTS 1 to skip provider-backed checkout creation checks
EOF
}

need_cmd() {
  command -v "$1" >/dev/null 2>&1 || fail "missing required command: $1"
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --help|-h)
      usage
      exit 0
      ;;
    --mode)
      [[ $# -ge 2 ]] || fail "missing value for --mode"
      MODE="$2"
      shift 2
      ;;
    --core)
      MODE="core"
      shift
      ;;
    --strict)
      MODE="strict"
      shift
      ;;
    --run-ticket-e2e)
      RUN_TICKET_E2E="1"
      shift
      ;;
    --no-ticket-e2e)
      RUN_TICKET_E2E="0"
      shift
      ;;
    *)
      fail "unknown argument: $1 (use --help)"
      ;;
  esac
done

case "${MODE}" in
  core|strict) ;;
  *)
    fail "invalid mode '${MODE}' (expected core|strict)"
    ;;
esac

if [[ -z "${ONBOARDING_ENABLED+x}" ]]; then
  if [[ "${MODE}" == "strict" ]]; then
    ONBOARDING_ENABLED="1"
  else
    ONBOARDING_ENABLED="0"
  fi
fi

if [[ -z "${REQUIRE_MEMBER_LOGIN+x}" ]]; then
  if [[ "${MODE}" == "strict" ]]; then
    REQUIRE_MEMBER_LOGIN="1"
  else
    REQUIRE_MEMBER_LOGIN="0"
  fi
fi

need_cmd npm
need_cmd jq
need_cmd curl

TMP_AUTH="$(mktemp)"
TMP_LOGIN="$(mktemp)"
TMP_VERIFY="$(mktemp)"
trap 'rm -f "${TMP_AUTH}" "${TMP_LOGIN}" "${TMP_VERIFY}"' EXIT
LOGIN_TOKEN=""
RESOLVED_ADMIN_TOKEN=""
RESOLVED_MEMBER_TOKEN=""

read_token_file() {
  local file="$1"
  [[ -f "${file}" ]] || return 1
  tr -d '\r\n' <"${file}"
}

persist_token() {
  local file="$1"
  local token="$2"
  local dir

  [[ -n "${file}" ]] || return 0
  dir="$(dirname "${file}")"
  if [[ ! -d "${dir}" ]]; then
    mkdir -p "${dir}" 2>/dev/null || {
      note "cannot create token directory ${dir}; continuing without writing token file"
      return 0
    }
  fi

  if ! (umask 077; printf '%s' "${token}" >"${file}") 2>/dev/null; then
    note "cannot write token file ${file}; continuing with in-memory token"
  fi
}

token_is_valid() {
  local token="$1"
  local code

  [[ -n "${token}" ]] || return 1

  code="$(curl -sS -o "${TMP_AUTH}" -w "%{http_code}" \
    "${BASE_URL}/api/auth/me" \
    -H "Authorization: Bearer ${token}")" || return 1

  [[ "${code}" == "200" ]] || return 1
  jq -e '.profile.id != null and .profile.churchId != null' "${TMP_AUTH}" >/dev/null 2>&1
}

login_admin() {
  local payload token challenge otp verify_payload code

  [[ -n "${ADMIN_IDENTIFIER:-}" ]] || fail "ADMIN_IDENTIFIER is required to login admin"
  [[ -n "${ADMIN_PASSWORD:-}" ]] || fail "ADMIN_PASSWORD is required to login admin"

  payload="$(jq -nc --arg identifier "${ADMIN_IDENTIFIER}" --arg password "${ADMIN_PASSWORD}" \
    '{identifier:$identifier,password:$password}')"

  code="$(curl -sS -o "${TMP_LOGIN}" -w "%{http_code}" \
    -X POST "${BASE_URL}/api/auth/login/admin" \
    -H "Content-Type: application/json" \
    -d "${payload}")" || fail "admin login request failed"

  [[ "${code}" == "200" ]] || fail "admin login failed (HTTP ${code})"

  token="$(jq -r '.token // empty' "${TMP_LOGIN}" 2>/dev/null || true)"
  challenge="$(jq -r '.twoFactor.challengeId // empty' "${TMP_LOGIN}" 2>/dev/null || true)"

  if [[ -z "${token}" && -n "${challenge}" ]]; then
    otp="${ADMIN_OTP:-}"
    [[ -n "${otp}" ]] || fail "admin login requires ADMIN_OTP for 2FA verification"

    verify_payload="$(jq -nc --arg challengeId "${challenge}" --arg code "${otp}" \
      '{challengeId:$challengeId,code:$code}')"

    code="$(curl -sS -o "${TMP_VERIFY}" -w "%{http_code}" \
      -X POST "${BASE_URL}/api/auth/login/admin/verify-2fa" \
      -H "Content-Type: application/json" \
      -d "${verify_payload}")" || fail "admin 2FA verify request failed"

    [[ "${code}" == "200" ]] || fail "admin 2FA verify failed (HTTP ${code})"
    token="$(jq -r '.token // empty' "${TMP_VERIFY}" 2>/dev/null || true)"
  fi

  [[ -n "${token}" ]] || fail "admin login returned no token"
  LOGIN_TOKEN="${token}"
}

login_member() {
  local payload token challenge otp verify_payload code

  [[ -n "${MEMBER_IDENTIFIER:-}" ]] || fail "MEMBER_IDENTIFIER is required to login member"
  [[ -n "${MEMBER_PASSWORD:-}" ]] || fail "MEMBER_PASSWORD is required to login member"

  payload="$(jq -nc --arg identifier "${MEMBER_IDENTIFIER}" --arg password "${MEMBER_PASSWORD}" \
    '{identifier:$identifier,password:$password}')"

  code="$(curl -sS -o "${TMP_LOGIN}" -w "%{http_code}" \
    -X POST "${BASE_URL}/api/auth/login/member" \
    -H "Content-Type: application/json" \
    -d "${payload}")" || fail "member login request failed"

  [[ "${code}" == "200" ]] || fail "member login failed (HTTP ${code})"

  token="$(jq -r '.token // empty' "${TMP_LOGIN}" 2>/dev/null || true)"
  challenge="$(jq -r '.twoFactor.challengeId // empty' "${TMP_LOGIN}" 2>/dev/null || true)"

  if [[ -z "${token}" && -n "${challenge}" ]]; then
    otp="${MEMBER_OTP:-}"
    [[ -n "${otp}" ]] || fail "member login requires MEMBER_OTP for 2FA verification"

    verify_payload="$(jq -nc --arg challengeId "${challenge}" --arg code "${otp}" \
      '{challengeId:$challengeId,code:$code}')"

    code="$(curl -sS -o "${TMP_VERIFY}" -w "%{http_code}" \
      -X POST "${BASE_URL}/api/auth/login/member/verify-2fa" \
      -H "Content-Type: application/json" \
      -d "${verify_payload}")" || fail "member 2FA verify request failed"

    [[ "${code}" == "200" ]] || fail "member 2FA verify failed (HTTP ${code})"
    token="$(jq -r '.token // empty' "${TMP_VERIFY}" 2>/dev/null || true)"
  fi

  [[ -n "${token}" ]] || fail "member login returned no token"
  LOGIN_TOKEN="${token}"
}

resolve_admin_token() {
  local candidate

  if [[ -n "${ADMIN_TOKEN:-}" ]]; then
    if token_is_valid "${ADMIN_TOKEN}"; then
      RESOLVED_ADMIN_TOKEN="${ADMIN_TOKEN}"
      return 0
    fi
    note "ADMIN_TOKEN is invalid/expired; trying fallback sources"
  fi

  candidate="$(read_token_file "${ADMIN_TOKEN_FILE}" || true)"
  if [[ -n "${candidate}" ]] && token_is_valid "${candidate}"; then
    RESOLVED_ADMIN_TOKEN="${candidate}"
    return 0
  fi

  note "admin token unavailable, logging in with credentials"
  LOGIN_TOKEN=""
  login_admin
  candidate="${LOGIN_TOKEN}"
  token_is_valid "${candidate}" || fail "admin token generated by login is invalid"
  persist_token "${ADMIN_TOKEN_FILE}" "${candidate}"
  RESOLVED_ADMIN_TOKEN="${candidate}"
}

resolve_member_token() {
  local candidate

  if [[ "${REQUIRE_MEMBER_LOGIN}" != "1" ]]; then
    RESOLVED_MEMBER_TOKEN="${MEMBER_TOKEN:-}"
    return 0
  fi

  if [[ -n "${MEMBER_TOKEN:-}" ]]; then
    if token_is_valid "${MEMBER_TOKEN}"; then
      RESOLVED_MEMBER_TOKEN="${MEMBER_TOKEN}"
      return 0
    fi
    note "MEMBER_TOKEN is invalid/expired; trying fallback sources"
  fi

  candidate="$(read_token_file "${MEMBER_TOKEN_FILE}" || true)"
  if [[ -n "${candidate}" ]] && token_is_valid "${candidate}"; then
    RESOLVED_MEMBER_TOKEN="${candidate}"
    return 0
  fi

  note "member token unavailable, logging in with credentials"
  LOGIN_TOKEN=""
  login_member
  candidate="${LOGIN_TOKEN}"
  token_is_valid "${candidate}" || fail "member token generated by login is invalid"
  persist_token "${MEMBER_TOKEN_FILE}" "${candidate}"
  RESOLVED_MEMBER_TOKEN="${candidate}"
}

echo "[gate] starting release gate"
echo "[gate] base_url=${BASE_URL}"
echo "[gate] mode=${MODE}"
echo "[gate] onboarding_enabled=${ONBOARDING_ENABLED}"
echo "[gate] require_member_login=${REQUIRE_MEMBER_LOGIN}"
echo "[gate] skip_public_giving=${SKIP_PUBLIC_GIVING:-0}"
echo "[gate] skip_provider_checkouts=${SKIP_PROVIDER_CHECKOUTS:-${SKIP_PUBLIC_GIVING:-0}}"
echo "[gate] run_ticket_e2e=${RUN_TICKET_E2E}"
echo "[gate] admin_token_file=${ADMIN_TOKEN_FILE}"
echo "[gate] member_token_file=${MEMBER_TOKEN_FILE}"

resolve_admin_token
ADMIN_TOKEN="${RESOLVED_ADMIN_TOKEN}"
[[ -n "${ADMIN_TOKEN}" ]] || fail "unable to resolve valid admin token"
pass "admin token ready"

resolve_member_token
MEMBER_TOKEN="${RESOLVED_MEMBER_TOKEN}"
if [[ "${REQUIRE_MEMBER_LOGIN}" == "1" ]]; then
  [[ -n "${MEMBER_TOKEN}" ]] || fail "unable to resolve valid member token"
  pass "member token ready"
fi

echo
echo "== 1) Phase status snapshot =="
npm run -s status:phase
pass "phase status snapshot"

echo
echo "== 2) Core platform smoke =="
BASE_URL="${BASE_URL}" \
ONBOARDING_ENABLED="${ONBOARDING_ENABLED}" \
REQUIRE_MEMBER_LOGIN="${REQUIRE_MEMBER_LOGIN}" \
SKIP_PUBLIC_GIVING="${SKIP_PUBLIC_GIVING:-0}" \
SKIP_PROVIDER_CHECKOUTS="${SKIP_PROVIDER_CHECKOUTS:-${SKIP_PUBLIC_GIVING:-0}}" \
ADMIN_IDENTIFIER="${ADMIN_IDENTIFIER:-}" \
ADMIN_PASSWORD="${ADMIN_PASSWORD:-}" \
ADMIN_OTP="${ADMIN_OTP:-}" \
ADMIN_TOKEN="${ADMIN_TOKEN}" \
MEMBER_IDENTIFIER="${MEMBER_IDENTIFIER:-}" \
MEMBER_PASSWORD="${MEMBER_PASSWORD:-}" \
MEMBER_TOKEN="${MEMBER_TOKEN}" \
npm run smoke:prod
pass "core platform smoke"

echo
echo "== 3) WhatsApp admin smoke =="
BASE="${BASE_URL}" TOKEN="${ADMIN_TOKEN}" npm run smoke:whatsapp:admin
pass "whatsapp admin smoke"

if [[ "${RUN_TICKET_E2E}" == "1" ]]; then
  echo
  echo "== 4) Ticket payment e2e (manual PayFast completion required) =="
  BASE="${BASE_URL}" \
  TOKEN="${ADMIN_TOKEN}" \
  PRICE="${PRICE:-149}" \
  WAIT_SECONDS="${WAIT_SECONDS:-420}" \
  POLL_SECONDS="${POLL_SECONDS:-5}" \
  REGISTER_AFTER_PAID="${REGISTER_AFTER_PAID:-1}" \
  npm run smoke:ticket:e2e
  pass "ticket payment e2e"
else
  echo
  echo "[gate note] RUN_TICKET_E2E=0, skipped manual PayFast ticket flow"
fi

echo
echo "[gate] RELEASE GATE PASSED"
