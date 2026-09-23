#!/usr/bin/env bash
set -euo pipefail

BASE="${BASE:-https://api.churpay.com}"
TOKEN="${TOKEN:-}"
SMOKE_TEMPLATE_KEY="${SMOKE_TEMPLATE_KEY:-SMOKE_WHATSAPP_ADMIN}"
SMOKE_PROVIDER_TEMPLATE="${SMOKE_PROVIDER_TEMPLATE:-churpay_smoke_whatsapp_admin}"
SMOKE_LOCALE="${SMOKE_LOCALE:-en_ZA}"

pass() { echo "[pass] $1"; }
fail() { echo "[fail] $1"; exit 1; }

require_cmd() {
  command -v "$1" >/dev/null 2>&1 || fail "missing required command: $1"
}

require_cmd curl
require_cmd jq

if [[ -z "${TOKEN}" && -f /root/.admin_token ]]; then
  TOKEN="$(tr -d '\r\n' </root/.admin_token)"
fi

[[ -n "${TOKEN}" ]] || fail "missing token; set TOKEN or create /root/.admin_token"
# smoke runs create test records: only in the demo church (scripts/lib/smoke-demo-guard.mjs; SMOKE_ALLOW_REAL_CHURCH=1 overrides)
BASE_URL="${BASE}" ADMIN_TOKEN="${TOKEN}" MEMBER_TOKEN="" node "$(dirname "${BASH_SOURCE[0]}")/lib/smoke-demo-guard.mjs" || fail "smoke:whatsapp:admin: refusing to run outside the demo church"

AUTH_CODE="$(curl -sS -o /tmp/whatsapp-smoke-auth.json -w "%{http_code}" \
  "${BASE}/api/auth/me" \
  -H "Authorization: Bearer ${TOKEN}")"
if [[ "${AUTH_CODE}" != "200" ]]; then
  cat /tmp/whatsapp-smoke-auth.json || true
  fail "auth failed (HTTP ${AUTH_CODE})"
fi
pass "token valid"

SETTINGS_CODE="$(curl -sS -o /tmp/whatsapp-smoke-settings.json -w "%{http_code}" \
  "${BASE}/api/admin/church-life/whatsapp/settings" \
  -H "Authorization: Bearer ${TOKEN}")"
if [[ "${SETTINGS_CODE}" != "200" ]]; then
  cat /tmp/whatsapp-smoke-settings.json || true
  fail "load settings failed (HTTP ${SETTINGS_CODE})"
fi

ENABLED="$(jq -r '.settings.enabled // false' /tmp/whatsapp-smoke-settings.json)"
PROVIDER="$(jq -r '.settings.provider // "LOG"' /tmp/whatsapp-smoke-settings.json)"
SENDER_NAME="$(jq -r '.settings.senderName // ""' /tmp/whatsapp-smoke-settings.json)"
FALLBACK="$(jq -r '.settings.fallbackToInApp // true' /tmp/whatsapp-smoke-settings.json)"

PATCH_SETTINGS_PAYLOAD="$(jq -nc \
  --argjson enabled "${ENABLED}" \
  --arg provider "${PROVIDER}" \
  --arg senderName "${SENDER_NAME}" \
  --argjson fallbackToInApp "${FALLBACK}" \
  '{enabled:$enabled,provider:$provider,senderName:$senderName,fallbackToInApp:$fallbackToInApp}')"

PATCH_SETTINGS_CODE="$(curl -sS -o /tmp/whatsapp-smoke-settings-patch.json -w "%{http_code}" \
  -X PATCH "${BASE}/api/admin/church-life/whatsapp/settings" \
  -H "Authorization: Bearer ${TOKEN}" \
  -H "Content-Type: application/json" \
  -d "${PATCH_SETTINGS_PAYLOAD}")"
if [[ "${PATCH_SETTINGS_CODE}" != "200" ]]; then
  cat /tmp/whatsapp-smoke-settings-patch.json || true
  fail "patch settings failed (HTTP ${PATCH_SETTINGS_CODE})"
fi
pass "settings read+write ok"

LIST_CODE="$(curl -sS -o /tmp/whatsapp-smoke-templates.json -w "%{http_code}" \
  "${BASE}/api/admin/church-life/whatsapp/templates" \
  -H "Authorization: Bearer ${TOKEN}")"
if [[ "${LIST_CODE}" != "200" ]]; then
  cat /tmp/whatsapp-smoke-templates.json || true
  fail "list templates failed (HTTP ${LIST_CODE})"
fi
pass "templates list ok"

UPSERT_PAYLOAD="$(jq -nc \
  --arg templateKey "${SMOKE_TEMPLATE_KEY}" \
  --arg providerTemplateName "${SMOKE_PROVIDER_TEMPLATE}" \
  --arg locale "${SMOKE_LOCALE}" \
  '{templateKey:$templateKey,providerTemplateName:$providerTemplateName,locale:$locale,status:"PENDING",active:true,requiredFields:["member_name"]}')"

UPSERT_CODE="$(curl -sS -o /tmp/whatsapp-smoke-template-upsert.json -w "%{http_code}" \
  -X POST "${BASE}/api/admin/church-life/whatsapp/templates" \
  -H "Authorization: Bearer ${TOKEN}" \
  -H "Content-Type: application/json" \
  -d "${UPSERT_PAYLOAD}")"
if [[ "${UPSERT_CODE}" != "201" && "${UPSERT_CODE}" != "200" ]]; then
  cat /tmp/whatsapp-smoke-template-upsert.json || true
  fail "upsert template failed (HTTP ${UPSERT_CODE})"
fi

TEMPLATE_ID="$(jq -r '.template.id // empty' /tmp/whatsapp-smoke-template-upsert.json)"
[[ -n "${TEMPLATE_ID}" ]] || fail "upsert template missing template id"
pass "template upsert ok (${TEMPLATE_ID})"

PATCH_TEMPLATE_PAYLOAD="$(jq -nc --arg providerTemplateName "${SMOKE_PROVIDER_TEMPLATE}" \
  '{providerTemplateName:$providerTemplateName,status:"PENDING",active:true,requiredFields:["member_name"]}')"
PATCH_TEMPLATE_CODE="$(curl -sS -o /tmp/whatsapp-smoke-template-patch.json -w "%{http_code}" \
  -X PATCH "${BASE}/api/admin/church-life/whatsapp/templates/${TEMPLATE_ID}" \
  -H "Authorization: Bearer ${TOKEN}" \
  -H "Content-Type: application/json" \
  -d "${PATCH_TEMPLATE_PAYLOAD}")"
if [[ "${PATCH_TEMPLATE_CODE}" != "200" ]]; then
  cat /tmp/whatsapp-smoke-template-patch.json || true
  fail "patch template failed (HTTP ${PATCH_TEMPLATE_CODE})"
fi
pass "template patch ok"

jq -n \
  --arg ok "true" \
  --arg base "${BASE}" \
  --arg templateKey "${SMOKE_TEMPLATE_KEY}" \
  --arg templateId "${TEMPLATE_ID}" \
  '{ok:($ok=="true"),base:$base,templateKey:$templateKey,templateId:$templateId}'

