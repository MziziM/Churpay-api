#!/usr/bin/env bash
# Remake public/og/sunday.png (the picture WhatsApp, Facebook and LinkedIn show beside a churpay.com link).
# Needs Google Chrome. Copy scripts/og-card.astro to src/pages/og-card.astro first; remove it afterwards.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CHROME="${CHROME:-/Applications/Google Chrome.app/Contents/MacOS/Google Chrome}"
cd "$HERE"
[[ -f src/pages/og-card.astro ]] || { echo "copy scripts/og-card.astro to src/pages/og-card.astro first" >&2; exit 1; }
npm run build >/dev/null
npx astro preview --port 4399 >/dev/null 2>&1 & PID=$!
trap 'kill $PID 2>/dev/null || true' EXIT
for i in $(seq 1 30); do curl -s -o /dev/null http://localhost:4399/og-card/ && break; sleep 0.5; done
mkdir -p public/og
"$CHROME" --headless=new --disable-gpu --hide-scrollbars --force-device-scale-factor=1 --window-size=1200,630 \
  --virtual-time-budget=4000 --screenshot="$HERE/public/og/sunday.png" http://localhost:4399/og-card/ >/dev/null 2>&1
echo "wrote public/og/sunday.png"
