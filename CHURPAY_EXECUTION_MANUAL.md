# ChurPay Execution Manual (Phase Tracker + Bit-by-Bit Testing)

Last updated: 2026-03-14

## 1) Current Status (Single Source of Truth)

Use this table to know exactly where we are before each deployment.

| Area | Status | Evidence |
|---|---|---|
| Phase 1: Payment provider abstraction (PayFast behind gateway) | DONE | Production checkout + register path stable, routes normalized |
| Phase 2: Webhook inbox + idempotent processing | DONE | `webhook_inbox` table live, ops CLI working |
| Phase 3: Reconciliation incidents/alerts | DONE | reliability endpoints/tables live and queryable |
| Phase 4: Ticketed event payment E2E | DONE | successful `PAID` intent + `PAYMENT_COMPLETED` event + registration |
| Phase 5: Auto growth campaigns | LIVE (NO AUDIENCE YET) | runs recorded, currently `SKIPPED` due to zero eligible at-risk audience |
| Phase 6: Operations/Growth rollout | DONE | production rollout completed |
| Phase 7: WhatsApp delivery controls backend | DONE | `smoke:whatsapp:admin` passing in production |
| Phase 8: Consent + reliability UI wiring | DONE | consent APIs, admin reliability, and mobile update shipped |
| Phase 9: Church admin portal revamp | DONE | admin shell/workflow revamp phases 1-3 live |
| Phase 10: Super admin portal revamp | DONE | super shell/workflow revamp phases 1-3 live |
| Mobile auth hardening | DONE | shared app login now preserves church admin/staff sessions |
| Android standalone push | DONE | Expo FCM V1 + Google IAM corrected; device push working |

## 2) Canonical Release Order (Always)

Run in this exact order to avoid drift.

1. Mac API deploy.
2. Mac web deploy.
3. Server verify (`drift + health + smoke`).
4. Admin portal cache/version verify.
5. Mobile OTA/build.
6. Smoke tests.
7. Record result in the run log (section 6).

## 2.1) Before Adding New Churches (Mandatory Go/No-Go Gate)

Run this from server (or Mac pointed to prod) and only onboard new churches when it passes.
Use `core` every day, `strict` before onboarding real churches.

Fast daily gate (`core` mode):

```bash
cd /var/www/churpay/repo/churpay-api
npm run gate:release -- --mode core
```

If admin token is missing/expired, provide admin login once:

```bash
cd /var/www/churpay/repo/churpay-api

ADMIN_IDENTIFIER="greatcommissionchurch07@gmail.com" \
ADMIN_PASSWORD="<admin-password>" \
ADMIN_OTP="<otp-if-required>" \
npm run gate:release -- --mode core
```

Pre-onboarding gate (`strict` mode):

```bash
cd /var/www/churpay/repo/churpay-api

ADMIN_IDENTIFIER="greatcommissionchurch07@gmail.com" \
ADMIN_PASSWORD="<admin-password>" \
ADMIN_OTP="<otp-if-required>" \
MEMBER_IDENTIFIER="<member-identifier>" \
MEMBER_PASSWORD="<member-password>" \
npm run gate:release -- --mode strict
```

Strict + full paid ticket verification (manual PayFast completion):

```bash
cd /var/www/churpay/repo/churpay-api

ADMIN_IDENTIFIER="greatcommissionchurch07@gmail.com" \
ADMIN_PASSWORD="<admin-password>" \
ADMIN_OTP="<otp-if-required>" \
MEMBER_IDENTIFIER="<member-identifier>" \
MEMBER_PASSWORD="<member-password>" \
PRICE=149 WAIT_SECONDS=420 POLL_SECONDS=5 REGISTER_AFTER_PAID=1 \
npm run gate:release -- --mode strict --run-ticket-e2e
```

Rule:
- `gate:release` PASS = go ahead to onboard churches.
- Any FAIL = fix first, rerun gate, then onboard.

## 3) Step-by-Step Commands

### Step 0: One-command phase snapshot

Run from Mac:

```bash
cd /Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api
npm run status:phase
```

Run on server:

```bash
cd /var/www/churpay/repo/churpay-api
npm run status:phase
```

### Step A: Mac API deploy

```bash
cd /Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api
REQUIRE_CLEAN_GIT=0 bash scripts/deploy-prod-from-mac.sh
```

### Step A.1: Mac web deploy

```bash
cd /Users/mzizimzwakhe/Documents/Churpay-demo
bash churpay-web/scripts/deploy-droplet.sh
```

### Step B: Server verify (single SSH, no nested SSH)

```bash
ssh -o ServerAliveInterval=20 -o ServerAliveCountMax=6 root@178.62.81.206 '
set -euo pipefail
cd /var/www/churpay/repo/churpay-api
npm run -s migrate:drift
curl -fsS https://api.churpay.com/health | jq .
npm run smoke:whatsapp:admin
pm2 status
'
```

### Step B.1: Confirm current production smoke baseline

Production baseline to preserve on each release:
- health
- admin auth
- giving
- ITN validation
- Growth gating
- Church Life endpoints
- volunteer governance
- small groups meetings/attendance
- broadcasts
- cache-busted admin assets

### Step C: Verify consent APIs (member/admin token)

```bash
BASE="https://api.churpay.com"
TOKEN="$(tr -d '\r\n' </root/.admin_token)"

curl -sS "$BASE/api/notifications/whatsapp-consent" \
  -H "Authorization: Bearer $TOKEN" | jq .

curl -sS -X PUT "$BASE/api/notifications/whatsapp-consent" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"whatsappOptIn":true,"consentContact":true,"consentData":true,"consentSource":"member_app"}' | jq .
```

### Step D: Verify admin portal has latest assets

```bash
curl -sS https://api.churpay.com/admin/ | grep -nE "/admin/styles.css\\?v=|/admin/app.js\\?v=|operationsReliabilityNotifications"
```

Expected:
- latest `app.js?v=...` and `styles.css?v=...`
- notification reliability IDs present in HTML

Current admin asset baseline:
- `/admin/styles.css?v=20260313u`
- `/admin/app.js?v=20260313u`

Also verify organization alias path:

```bash
BASE="https://api.churpay.com"
curl -i -sS "$BASE/api/auth/organizations/join" \
  -H "Content-Type: application/json" \
  -d '{"joinCode":"GCCOC-1234"}' | sed -n '1,60p'
```

Expected:
- `HTTP 200`
- body contains both `church` and `organization` keys

### Step E: Mobile rollout (Phase 8 UI visible to users)

Run from Mac in app root:

```bash
cd /Users/mzizimzwakhe/Documents/Churpay-demo

# Fast rollout (OTA)
npx eas update --branch production --message "describe the user-facing mobile change"

# Or store build
npx eas build --platform android --profile production
npx eas build:list --platform android --limit 3
```

Latest known mobile auth hotfix:

```bash
cd /Users/mzizimzwakhe/Documents/Churpay-demo
npx eas update --branch production --message "fix: keep church admin sessions privileged on mobile login"
```

Latest known published OTA for that fix:
- Update group: `a63ce6c3-8056-4e64-8222-2967229c3ead`
- Android: `019ce87e-80af-75bf-ac48-77e8481dfd4b`
- iOS: `019ce87e-80af-786f-8bff-b58513dbd6e4`

### Step E.1: Android standalone push prerequisites

Before testing Android production push on a standalone build, verify:
- Expo/EAS Android FCM V1 credentials are configured for `com.churgroup.churpaydemo`
- API env has `PUSH_PROVIDER=expo`
- Firebase/Google Cloud project is `churpay-30082`
- service account `churpay-analytics@churpay-30082.iam.gserviceaccount.com` has role `Firebase Cloud Messaging API Admin`
- `Firebase Cloud Messaging API` is enabled in Google Cloud

## 4) Bit-by-Bit Test Checklist (Manual UAT)

Mark pass/fail each item.

1. Health + drift are clean.
   - Pass when `/health` is `{ok:true}` and `migrate:drift` shows `0 drift`.
2. PM2 topology correct.
   - Pass when `churpay-api` has 2 cluster instances and `churpay-workers` is online.
3. WhatsApp admin backend smoke.
   - Pass when `npm run smoke:whatsapp:admin` shows all `[pass]`.
4. Consent endpoint behavior.
   - Pass when `GET` returns consent object and `PUT` updates `consentUpdatedAt`.
5. Admin reliability data load.
   - Pass when notification summary/outbox/delivery endpoints return `ok:true`.
6. Ticketed event payment flow.
   - Pass when payment intent reaches `PAID`, event row written in `payment_events`, register returns `201`.
7. Webhook reliability queue.
   - Pass when no stuck `RETRY`/`FAILED` rows for new successful transactions.
8. Mobile UI behavior.
   - Pass when Profile screen shows WhatsApp consent card, save action works, and church admins still land in the correct admin/staff flow after login.

9. Mobile admin login preservation.
   - Pass when a church admin/staff account signs in on iPhone or Android and does not get downgraded into member flow.

10. Android standalone push.
   - Pass when a fresh production test push reaches the physical Android phone, not only Expo/dev surfaces.

## 5) Weekly “Where Are We?” Command Pack

Run this weekly and paste output into your run log:

```bash
cd /Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api
npm run status:phase
```

## 6) Run Log Template (Fill Each Deployment)

```text
Date (UTC):
Operator:
Git SHA:

Step A (Mac deploy): PASS/FAIL
Step B (server verify): PASS/FAIL
Step C (consent endpoints): PASS/FAIL
Step D (admin asset/version check): PASS/FAIL
Step E (mobile OTA/build): PASS/FAIL

Ticket payment e2e: PASS/FAIL
Webhook inbox health: PASS/FAIL
Admin reliability screen: PASS/FAIL
Mobile admin login preservation: PASS/FAIL
Android standalone push: PASS/FAIL

Open issues:
Next action owner:
Next review date:
```

## 7) Exit Criteria Before Real-Church Expansion

Do not scale onboarding until all are true for 7 consecutive days:

1. `migrate:drift` stays clean in each deploy.
2. No unresolved `FAILED` webhook rows for new successful payments.
3. Ticket checkout -> payment -> registration works without manual DB intervention.
4. WhatsApp consent + admin template/settings flows stay green.
5. PM2 cluster + workers stable with no recurring crash loops.
6. Church admin mobile login consistently preserves admin/staff session on both iPhone and Android.
7. Android standalone production push reaches devices reliably.
