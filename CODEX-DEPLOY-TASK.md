# Codex Deploy Task: Dark Mode Emails + PDF Receipts

## What to deploy

Branch `claude/hardcore-knuth` contains all changes. Merge into `main` and deploy to production.

## Steps

1. **Merge the branch:**
```bash
cd /var/www/churpay/repo
git fetch origin
git checkout main
git merge origin/claude/hardcore-knuth --no-edit
```

2. **Install new dependency (pdfkit):**
```bash
cd /var/www/churpay/repo/churpay-api
npm install
```

3. **Restart the application:**
```bash
pm2 reload ecosystem.config.cjs
```

4. **Verify deployment:**
```bash
pm2 status
pm2 logs churpay-api --lines 20
```

## What changed

### New files (churpay-api/src/)
- `payment-notification-email.js` — 4 email builders (success, failed, recurring, cash)
- `invoice-pdf.js` — PDF receipt/invoice generation with pdfkit (dark theme + Churpay logos)
- `routes.receipts.js` — Download endpoints + HMAC token auth for email links

### Modified files
- `email-branding.js` — BRAND constants switched to dark mode (#0A0A0A bg, #141414 card, light text)
- `index.js` — mounts receipt routes
- `payments/apply-payment-event.js` — triggers success/failed emails on payment events
- `routes.payments.js` — triggers cash receipt email on admin confirm
- `package.json` — added pdfkit dependency

### New dependency
- `pdfkit` (PDF generation, no headless browser needed)

## Environment variables (optional)

Add to `/etc/churpay/churpay-api.env`:

```
PAYMENT_NOTIFICATION_EMAILS_ENABLED=1
```

This enables payment notification emails. Leave unset or `0` to keep them off until ready to test.

## Endpoints added

- `GET /api/transactions/:id/receipt` — authenticated member downloads giving receipt PDF
- `GET /api/subscriptions/:id/invoice` — authenticated member downloads subscription invoice PDF  
- `GET /api/receipts/download?token=HMAC` — tokenised download link for email CTAs (no login needed, 30-day expiry)
