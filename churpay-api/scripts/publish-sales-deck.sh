#!/usr/bin/env bash
# Rebuilds the sales presentation and puts it in the owner portal (Sales CRM › Presentation):
# brand/documents/sales-presentation.src.html → public/super/docs/sales-presentation.html + the PDF beside it.
# Run after any change to the deck, then deploy as usual.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
DOCS="$ROOT/brand/documents"
OUT="$ROOT/churpay-api/public/super/docs"
CHROME="/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
mkdir -p "$OUT"
python3 "$DOCS/build.py" >/dev/null
cp "$DOCS/dist/sales-presentation.html" "$OUT/sales-presentation.html"
# the reps' card-giving price sheet (founder 2026-11-09: 'Add the button' in Sales › Presentation)
cp "$DOCS/dist/card-giving-price-sheet.html" "$OUT/card-giving-prices.html"
"$CHROME" --headless=new --disable-gpu --no-pdf-header-footer --virtual-time-budget=8000 \
  --print-to-pdf="$OUT/Churpay-sales-presentation.pdf" "file://$DOCS/dist/sales-presentation.html" 2>/dev/null
cp "$OUT/Churpay-sales-presentation.pdf" "$ROOT/presentations/Churpay-sales-presentation.pdf" 2>/dev/null || true
echo "[sales-deck] $(du -h "$OUT/sales-presentation.html" | cut -f1) slides, $(du -h "$OUT/Churpay-sales-presentation.pdf" | cut -f1) PDF in public/super/docs"
