#!/usr/bin/env bash
set -euo pipefail

# Production deploy helper for the API droplet.
# Assumes:
# - repo at /var/www/churpay/repo/churpay-api
# - PM2 app name: churpay-api

APP_CFG="${APP_CFG:-/var/www/churpay/repo/churpay-api/deploy/ecosystem.config.cjs}"
APP_NAME="${APP_NAME:-churpay-api}"
SMOKE_ENFORCE="${SMOKE_ENFORCE:-0}"
BASE_URL="${BASE_URL:-https://api.churpay.com}"
API_IP="${API_IP:-}"
UPSTREAM_WAIT_RETRIES="${UPSTREAM_WAIT_RETRIES:-60}"
PUBLIC_WAIT_RETRIES="${PUBLIC_WAIT_RETRIES:-40}"
EXTERNAL_TARGET_JOIN_CODE="${EXTERNAL_TARGET_JOIN_CODE:-}"
EXTERNAL_CASH_AMOUNT="${EXTERNAL_CASH_AMOUNT:-10.00}"

cd "$(dirname "$0")/.."

echo "[deploy] cwd=$(pwd)"
echo "[deploy] install prod dependencies"
if ! npm ci --omit=dev; then
  echo "[deploy] npm ci failed; falling back to npm install"
  npm install --omit=dev
fi

echo "[deploy] run migrations"
npm run migrate

echo "[deploy] apply pm2 ecosystem ($APP_NAME, reload-first)"
if pm2 describe "$APP_NAME" >/dev/null 2>&1; then
  pm2 reload "$APP_CFG" --only "$APP_NAME" --update-env
else
  pm2 start "$APP_CFG" --only "$APP_NAME" --update-env
fi
pm2 save

echo "[deploy] wait for local upstream"
upstream_ok=0
for i in $(seq 1 "${UPSTREAM_WAIT_RETRIES}"); do
  if curl -fsS http://127.0.0.1:8080/health >/dev/null; then
    echo "[deploy] local upstream ready in ${i}s"
    upstream_ok=1
    break
  fi
  sleep 1
done
if [[ "${upstream_ok}" != "1" ]]; then
  echo "[deploy] local upstream did not become healthy"
  exit 1
fi

echo "[deploy] reload nginx"
nginx -t
systemctl reload nginx

if [[ "${SMOKE_ENFORCE}" == "1" ]]; then
  echo "[deploy] running strict end-to-end smoke gate"
  if [[ -z "${ADMIN_TOKEN:-}" ]]; then
    : "${ADMIN_IDENTIFIER:?ADMIN_IDENTIFIER is required when SMOKE_ENFORCE=1 and ADMIN_TOKEN is not set}"
    : "${ADMIN_PASSWORD:?ADMIN_PASSWORD is required when SMOKE_ENFORCE=1 and ADMIN_TOKEN is not set}"
  fi
  if [[ -z "${MEMBER_TOKEN:-}" ]]; then
    : "${MEMBER_IDENTIFIER:?MEMBER_IDENTIFIER is required when SMOKE_ENFORCE=1 and MEMBER_TOKEN is not set}"
    : "${MEMBER_PASSWORD:?MEMBER_PASSWORD is required when SMOKE_ENFORCE=1 and MEMBER_TOKEN is not set}"
  fi

  health_curl=(curl -sS --connect-timeout 10 --max-time 15)
  if [[ -n "${API_IP}" ]]; then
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
    health_curl+=(--resolve "${host}:${port}:${API_IP}")
  fi

  echo "[deploy] wait for public health before smoke"
  public_ok=0
  for i in $(seq 1 "${PUBLIC_WAIT_RETRIES}"); do
    set +e
    code="$("${health_curl[@]}" -o /dev/null -w "%{http_code}" "${BASE_URL}/health")"
    rc=$?
    set -e
    if [[ "${rc}" == "0" && "${code}" == "200" ]]; then
      echo "[deploy] public health ready in ${i}s"
      public_ok=1
      break
    fi
    sleep 1
  done
  if [[ "${public_ok}" != "1" ]]; then
    echo "[deploy] public health did not become ready before smoke"
    exit 1
  fi

  BASE_URL="${BASE_URL}" \
  API_IP="${API_IP}" \
  EXTERNAL_TARGET_JOIN_CODE="${EXTERNAL_TARGET_JOIN_CODE}" \
  EXTERNAL_CASH_AMOUNT="${EXTERNAL_CASH_AMOUNT}" \
  bash scripts/smoke-prod.sh
fi

echo "[deploy] done"
