#!/usr/bin/env bash
# Publish an over-the-air app update to the production channel, with guards learned the hard way (2026-09-13):
#  - refuse while .env.local exists (it points the app at a local API and gets baked into the bundle)
#  - refuse unless the bundled API address is the production one
set -euo pipefail
cd "$(dirname "$0")/.."
MESSAGE="${1:?usage: scripts/publish-app-update.sh \"message\" [channel]}"
CHANNEL="${2:-production}"
if [[ -f .env.local ]]; then
  echo "[publish] refusing: .env.local exists ($(cat .env.local | tr '\n' ' ')). Remove it first." >&2
  exit 1
fi
EXPECTED="$(grep -E '^EXPO_PUBLIC_API_BASE_URL=' .env | cut -d= -f2-)"
if [[ "$EXPECTED" != https://api.churpay.com/api ]]; then
  echo "[publish] refusing: .env EXPO_PUBLIC_API_BASE_URL is '$EXPECTED', expected https://api.churpay.com/api" >&2
  exit 1
fi
OUT="$(mktemp -d)"
trap 'rm -rf "$OUT"' EXIT
echo "[publish] exporting a check bundle…"
npx expo export --platform ios --output-dir "$OUT" --no-minify >/dev/null 2>&1
BUNDLE="$(ls "$OUT"/_expo/static/js/ios/*.hbc 2>/dev/null | head -1)"
if [[ -z "$BUNDLE" ]]; then echo "[publish] refusing: export produced no bundle" >&2; exit 1; fi
if strings "$BUNDLE" | grep -q "localhost:4010\|10.0.2.2:4010"; then
  echo "[publish] refusing: the bundle contains a local API address" >&2
  exit 1
fi
if ! strings "$BUNDLE" | grep -q "api.churpay.com/api"; then
  echo "[publish] refusing: the bundle does not contain the production API address" >&2
  exit 1
fi
echo "[publish] bundle points at production. Publishing to channel '$CHANNEL'…"
npx eas update --channel "$CHANNEL" --message "$MESSAGE" --non-interactive
