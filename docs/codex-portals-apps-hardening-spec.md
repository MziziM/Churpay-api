# Codex Task Spec — Portals & Apps Hardening (pre-3000-church launch)

Source: deep audit, 2026-06-24. Scope of THIS spec = client surfaces only:
**mobile app** (`App.js`, `src/`), **web member portal** (`churpay-web/`), **beta admin portal** (`churpay-api/public/admin/beta.html`).

> Two CRITICAL backend security blockers (cross-tenant IDOR in `routes.payments.js:9646`;
> SUPPORT→OWNER escalation in `routes.auth.js:2680`) are **out of scope here** — they have a
> separate backend spec. Do not touch them in this task.

Each task is independent. Keep existing code style. Do not refactor unrelated code.
Do **not** modify the locked onboarding wizard (`CHURPAY_UI_UX_LOCK.md`).

---

## BACKEND DEPENDENCIES (must ship with the client changes)

Two client tasks below (M2, W2) require a matching server change. Flag to backend owner:

- **`POST /api/payment-intents` must accept and honor an idempotency key.** Read header
  `Idempotency-Key` (UUID). If an intent already exists for `(member, key)`, return the
  **existing** intent instead of creating a new one. Required by **M2**.
- **`POST /api/payment-intents` must reject amounts above a max** (e.g. `R 1,000,000`) and
  amounts with >2 decimal places, returning `400`. Client caps are UX only; server is the
  source of truth. Required by **M2/W2**.

---

# MOBILE APP

## M1 — Store auth token in SecureStore by default (HIGH)

**File:** `src/api.js`, `setSessionToken` (≈ lines 325–352).

**Problem:** The JWT is only written to encrypted SecureStore when the user has opted into
biometrics. The default (biometrics off) path writes the token to **plaintext AsyncStorage**
(`src/api.js:349-351`). Most congregants never enable biometrics, so their 12h token sits
unencrypted and is readable on a rooted/shared device.

**Change:** Make SecureStore the default at-rest store, independent of the biometric UX flag.
Biometric opt-in only controls `requireAuthentication` (the unlock prompt), not whether
encryption is used.

- In `setSessionToken`, **always** attempt `writeSecureToken(normalizedToken, { requireAuthentication: biometricEnabled, promptMessage: "Unlock ChurPay" })`.
  - On success: `AsyncStorage.multiRemove([TOKEN_KEY, LEGACY_TOKEN_KEY])`.
  - On failure (SecureStore unavailable on the device): fall back to the current
    `AsyncStorage.setItem(TOKEN_KEY, ...)` path so login still works.
- Mirror the read side: `loadSessionToken` must try `readSecureToken()` first, then fall back
  to AsyncStorage (keep the existing migration that clears plaintext once secured).

**Acceptance:**
- Fresh install, biometrics OFF → after login, token is in SecureStore, **not** in AsyncStorage
  (`TOKEN_KEY`/`LEGACY_TOKEN_KEY` absent).
- Device without SecureStore module → login still succeeds via AsyncStorage fallback.
- Existing biometric-on users: unchanged behavior.

## M2 — Idempotency key + longer timeout on payment-intent creation (HIGH — Sunday risk)

**Files:** `src/api.js` (`createPaymentIntent` ≈ line 762; timeout consts ≈ line 11), plus the
give call sites in `App.js` (`createIntent` ≈ line 12717).

**Problem:** `createPaymentIntent` POSTs to `/payment-intents` with the **default 8s timeout**
(`DEFAULT_TIMEOUT = 8000`) and **no idempotency key**. On congested Sunday wifi the POST can
exceed 8s; the app shows "timed out" while the server may already have created the intent; the
user taps Give again → a second intent is created. This is the platform's only realistic
double-give path.

**Change:**
1. Add a payment timeout constant (e.g. `PAYMENT_WRITE_TIMEOUT = 25000`) and pass it as the
   request's `timeoutMs` for the `/payment-intents` POST (the request helper already supports a
   per-call `timeoutMs`, see the read-timeout usage).
2. Generate one idempotency key **per give attempt** and reuse it across retries of that same
   attempt (so a retry dedupes, but a genuinely new gift gets a new key). Recommended: create
   the key in `App.js` `createIntent` when the user first taps Give (e.g. a `useRef` reset when
   amount/fund changes), and pass it into `createPaymentIntent({ ..., idempotencyKey })`.
3. In `createPaymentIntent`, send it as request header `Idempotency-Key: <uuid>`.
4. Use a UUID source already available in the app (e.g. `expo-crypto` `randomUUID`, or
   `Crypto.randomUUID()` if present); do not add a new heavy dependency.

**Acceptance:**
- Two identical `createPaymentIntent` calls with the same `Idempotency-Key` result in **one**
  intent (verified against the backend dedupe).
- A timeout on the first POST followed by a user re-tap reuses the same key → no second intent.
- A new gift (changed amount/fund) uses a fresh key.
- The `/payment-intents` POST no longer aborts at 8s; it allows ~25s.

## M3 — Verify DEMO_MODE is off in the production build (verification, not code)

**File:** `src/api.js:18-20` (`DEMO_MODE` gated by `EXPO_PUBLIC_DEMO_MODE`).

**Task:** Confirm `EXPO_PUBLIC_DEMO_MODE` is unset/false in the production EAS profile
(`eas.json` / build env). Add a CI or build-time assertion that fails the production build if
`EXPO_PUBLIC_DEMO_MODE` is truthy, so the `/simulate-payment` path can never ship to congregants.

**Acceptance:** Production build with `EXPO_PUBLIC_DEMO_MODE=true` fails fast; default prod build
has DEMO_MODE false.

---

# WEB MEMBER PORTAL (`churpay-web/`)

## W1 — Add a fetch timeout to the member-portal API client (MEDIUM)

**File:** `churpay-web/src/MemberPortalPage.jsx`, `apiRequest` (line 397; `fetch` at line 402).

**Problem:** `apiRequest` calls `fetch` with no AbortController/timeout. On a stalled connection
a give/login hangs indefinitely (button stuck on "Opening Paystack…") with no recovery but a
page reload. (The church-search code at lines 721–722 already shows the AbortController pattern
to follow.)

**Change:** Wrap the `fetch` in an `AbortController` with a ~15–20s timeout. On abort, throw a
clear error (e.g. `"Network is slow — please try again."`) so existing catch/error UI surfaces
it. Respect any caller-passed `signal` (compose with the timeout controller).

**Acceptance:** A request to an unresponsive endpoint rejects within ~20s with a readable error;
the give/login buttons re-enable; no indefinite hang.

## W2 — Cap amount and round before sending (MEDIUM)

**File:** `churpay-web/src/MemberPortalPage.jsx` — amount validation (`hasValidAmount` ≈ line 647),
give submit body (`/api/payment-intents` ≈ line 1755), `roundCurrency` (line 190).

**Problem:** `hasValidAmount` blocks 0/negative/NaN but has **no upper bound** and **no decimal
enforcement**. `100.999` passes; `roundCurrency` is used for *display* totals only, while the raw
`amount` is what's sent in the body → displayed total can differ from the charged amount, and an
absurd amount (`99999999.99`) can be submitted.

**Change:**
1. Add a max: `const MAX_GIFT_AMOUNT = 1_000_000;` reject `amount > MAX_GIFT_AMOUNT` with a clear
   message.
2. Send `roundCurrency(amount)` (2dp) in the request body, **not** the raw input, so charged ==
   displayed.
3. Reject >2 decimal places at validation (or round on input).

**Acceptance:** Amounts >R1,000,000 are blocked client-side; the body amount always equals the
displayed donation amount to the cent; `100.999` cannot be submitted as-is.

## W3 — Reduce token-storage blast radius (HIGH)

**File:** `churpay-web/src/MemberPortalPage.jsx:149,173` (`SESSION_STORAGE_KEY`, stores
`{ token, profile }` in `localStorage`).

**Problem:** The JWT **and** full member PII (name, email, phone, church) live in `localStorage`,
readable by any script on the origin → any future XSS exfiltrates a live token + PII.

**Preferred fix (coordinate w/ backend):** Move the token to an `HttpOnly; Secure; SameSite=Strict`
cookie set by the backend on login; the SPA stops reading the token from JS and relies on the
cookie (add `credentials: "include"` to `apiRequest`). Keep only non-sensitive display fields in
memory/localStorage.

**Interim fix (ship now if cookie work is deferred):**
1. Store **only the token** in localStorage, not the full profile — re-fetch profile from the API
   on load (`GET /api/member/me` or equivalent) instead of persisting PII.
2. Add a strict **Content-Security-Policy** (via the hosting headers / `index.html` meta or the
   `vite.config.js` build) — `default-src 'self'`, explicit allow-list for Paystack, GTM,
   quickchart, fonts — to shrink the XSS surface that makes localStorage tokens dangerous.

**Acceptance (interim):** localStorage no longer contains member PII; only the token persists; a
CSP header is present and the app still loads (Paystack/GTM/QR allowed). **Acceptance (preferred):**
token is no longer accessible via `localStorage`/JS; authenticated requests succeed via cookie.

---

# BETA ADMIN PORTAL (`churpay-api/public/admin/beta.html`)

## P1 — Wire or hide the decorative filter pills (MEDIUM — demo credibility)

**File:** `churpay-api/public/admin/beta.html` — handler ≈ line 6114; pills used at lines 92
(Today/This week), 156 (Live/Ended), 192 (Open/Contacted).

**Problem:** These `.ctab` pills highlight and fire a toast ("This week selected") but **do not
filter the table below**. A church admin who clicks one sees the data not change — reads as fake.

**Change (pick one):**
- **Preferred:** wire each pill to actually filter/re-fetch its table body
  (`homeRecentGivingBody`, `betaGivingLinksBody`, `betaPeopleFollowupsBody`).
- **Fast/safe:** remove the inactive pill(s) and the misleading toast so only the active state
  shows and nothing invites a no-op click.

**Acceptance:** No clickable control on the overview cards changes its highlight/toast without a
corresponding change in the data shown.

---

## Suggested order
1. M2 + backend idempotency (Sunday double-give) — highest real-world risk.
2. M1, W3 (token storage).
3. W1, W2 (timeout, amount cap).
4. M3, P1.
