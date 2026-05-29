# Keep ChurPay live without Paystack — reactivate PayFast

**Author:** Claude · **For:** Codex · **Date:** 2026-05-29
**Context:** Paystack has put ChurPay's account on a compliance hold, so the Paystack gateway can't process payments. We need giving/payments working in the meantime.

## TL;DR
**Don't build a new gateway — un-retire PayFast.** The full PayFast integration is still in the codebase (14.9k-line gateway, per-church encrypted credentials, ITN webhook, return/cancel/checkout routes, DB columns). It was *fenced off* with "retired" guards when ChurPay switched its default to Paystack. Removing those guards + flipping config brings it back. Estimated effort: **hours, fully reversible.**

Peach and Ozow are **34-line stubs** — not real options without weeks of work. PayFast is the only complete alternative, and it's literally ChurPay's original model ("PayFast for churches").

## Why PayFast also satisfies the compliance concern
PayFast is connected **per church** — each church stores its **own PayFast merchant credentials** (`payfast-church.js`, encrypted via `PAYFAST_CREDENTIAL_ENCRYPTION_KEY`). Giving settles **directly to the church's PayFast account**; ChurPay never takes custody of donor funds — the same clean model that answers the Paystack review. **Keep `PAYFAST_GLOBAL_FALLBACK_ENABLED=false`** so funds never route through a single ChurPay merchant account (that would re-create the aggregation problem).

---

## What's already in place (verified)
| Piece | Location | Status |
|---|---|---|
| Gateway class | `payments/payfast-gateway.js:73` `export class PayFastGateway extends PaymentGateway` | ✅ intact |
| Church connect/status/disconnect | `routes.payments.js:13688/13714/13778` (`/churches/payfast/*`, `requireAdmin`) | ✅ intact, shadowed by guard |
| Initiate / return / checkout / cancel | `routes.payments.js:13202/13320/13343/13369` | ✅ intact, shadowed by guard |
| ITN webhook | `routes.payments.js:13443` → `handlePayfastItn`, `payfastItnRawParser` (`routes.webhooks.js`); raw-body bypass `index.js:290` | ✅ intact |
| Church credential storage | `payfast-church.js` (`payfast_connected`, encrypted creds) + DB columns | ✅ intact |
| Provider registry | `payments/payment-provider-config.js` | ⚠️ `payfast` in `RETIRED_PAYMENT_PROVIDERS` |

## What's blocking it (the only guards to remove)
1. `payments/payment-provider-config.js:5` — `RETIRED_PAYMENT_PROVIDERS = ["payfast"]` → forces `isPaymentProviderEnabled("payfast") === false`.
2. `payments/payment-gateway-factory.js` — `getGatewayInstance` has no `payfast` branch, and `resolveEnabledProvider` throws `"PayFast has been retired…"` (≈ line 32).
3. `routes.payments.js:13199-13200` — two catch-alls that shadow every real PayFast route:
   ```js
   router.all(/^\/payfast(\/|$)/, (_req, res) => sendPayfastRetired(res));
   router.all(/^\/churches\/payfast(\/|$)/, (_req, res) => sendPayfastRetired(res));
   ```

---

## Reactivation steps (Codex)

### 1. Provider config — `payments/payment-provider-config.js`
- Change `RETIRED_PAYMENT_PROVIDERS` to `Object.freeze([])` (or remove `"payfast"`).
- Ensure `ENABLEMENT_ENV_KEYS` has `payfast: ["PAYMENTS_ENABLE_PAYFAST"]` so the flag controls it. (`DEFAULT_PAYMENT_PROVIDER === provider` also auto-enables — see step 4.)

### 2. Gateway factory — `payments/payment-gateway-factory.js`
- Import: `import { PayFastGateway } from "./payfast-gateway.js";`
- In `getGatewayInstance`, add before the `else throw`:
  ```js
  } else if (normalizedProvider === "payfast") {
    gateway = new PayFastGateway();
  ```
- In `resolveEnabledProvider`, delete the `isPaymentProviderRetired` throw path for payfast (it's covered now by step 1 returning `[]`).

### 3. Routes — `routes.payments.js`
- **Delete the two catch-alls at 13199–13200.** This re-exposes `/payfast/initiate`, `/payfast/return`, `/payfast/checkout`, `/payfast/cancel`, `/payfast/itn`, and `/churches/payfast/{status,connect,disconnect}`.
- Leave `sendPayfastRetired` defined but unreferenced (or delete) — your call.

### 4. Environment / secrets
```
DEFAULT_PAYMENT_PROVIDER=payfast        # or set churches.payment_provider='payfast' per church
PAYMENTS_ENABLE_PAYFAST=true
PAYFAST_MODE=live                        # sandbox first to test
PAYFAST_CREDENTIAL_ENCRYPTION_KEY=<32-byte random>   # mandatory for /churches/payfast/connect
PAYFAST_GLOBAL_FALLBACK_ENABLED=false    # IMPORTANT: keep off (no single-merchant custody)
PAYFAST_RETURN_URL=https://api.churpay.com/api/payfast/return
PAYFAST_CANCEL_URL=https://api.churpay.com/api/payfast/cancel
PAYFAST_NOTIFY_URL=https://api.churpay.com/webhooks/payfast/itn
PAYFAST_APP_DEEP_LINK_BASE=churpaydemo://payfast
```

### 5. Per-church onboarding
Each live church must connect its PayFast merchant credentials via the portal (`POST /api/churches/payfast/connect`). Until connected, that church can't receive giving (correct — no main-account fallback). Provide a short admin task list / email to get churches connected.

### 6. Test (sandbox → live)
- Connect a test church's PayFast **sandbox** creds → run a giving payment → confirm ITN hits `/webhooks/payfast/itn` → transaction marked PAID → receipt issued.
- Verify the **web** (`churpay-api/public/give.html`) and **mobile** (`GiveScreen`/`ConfirmScreen`) checkout follow the PayFast redirect (`/payfast/checkout` / `payfastProcessUrl`) rather than assuming Paystack. They were provider-agnostic historically — re-verify after the default flip.
- Smoke-test refunds/disputes paths if used.

### 7. Rollback
Reverse steps 1–4 (re-add `"payfast"` to retired, restore the catch-alls, set `DEFAULT_PAYMENT_PROVIDER=paystack`). Once Paystack lifts the hold, you can run **both**: per-church `payment_provider` lets some churches use Paystack and others PayFast simultaneously.

---

## Design / UX touches (my lane — flag if you want specs)
- **Checkout trust line:** the give flow currently reads "powered by Paystack" — switch to PayFast (or make it provider-aware from the resolved gateway). Don't show a provider the church isn't on.
- **Church PayFast-connect screen:** make the admin connect flow clear (where to find Merchant ID/Key/Passphrase, sandbox vs live, a "Connected ✓" state). This is the gating step for go-live; worth a clean onboarding card.
- **Provider-agnostic giving UI:** ensure no hardcoded Paystack logos/copy in `give.html` or the mobile give/confirm screens — drive branding from the resolved provider.
- **Status surface:** an admin banner — "Giving is live via PayFast" / "Connect PayFast to start receiving" — so churches aren't confused during the switch.

## Recommendation
Reactivate PayFast now as the default, get churches connected, and keep the Paystack reply/review running in parallel. When Paystack returns, the multi-provider routing lets you offer both per church — no lock-in, and a real failover for the future.
