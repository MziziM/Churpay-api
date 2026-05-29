# Churpay platform audit & fix specs

**Author:** Claude (design/architecture review) · **For:** Codex (implementation)
**Date:** 2026-05-29
**Surfaces audited:** Expo mobile app (root), web (`churpay-web`), API (`churpay-api`), brand assets, repo hygiene. All findings are evidence-backed (commands + line counts as of this date — re-verify before acting).

## Severity summary

| # | Finding | Severity | Effort | ROI |
|---|---|---|---|---|
| 1 | 15 MB TTF fonts + 6.4 MB hero PNG | 🔴 High | S–M | ★★★★★ |
| 2 | `dist/` committed to git (~doubles repo asset weight) | 🔴 High | S | ★★★★★ |
| 3 | Brand inconsistency / 13+ logo variants, no canonical mark | 🔴 High | S–M | ★★★★ |
| 4 | Design tokens not enforced (53% colors hardcoded) | 🔴 High | M | ★★★★ |
| 5 | Empty/loading/error states (projects + others) | 🟠 Med | M | ★★★★ |
| 6 | Monolithic files (mobile App.js 24k, payments 44k, styles 15.6k) | 🟠 Med | L | ★★★ |
| 7 | No security headers (helmet/CSP/HSTS) | 🟠 Med | S | ★★★ |
| 8 | No frontend/mobile tests | 🟠 Med | M | ★★★ |
| 9 | Repo clutter (loose mockups, docs, old keystores) | 🟡 Low | S | ★★ |
| 10 | Minor: inline styles, console.logs, TODOs | 🟡 Low | S | ★ |

**Already solid (don't regress):** CORS allowlist + custom rate limiting (`churpay-api/src/index.js`), accessibility baseline (alt text present, ARIA used, no `div onClick`), 17 API integration tests, secrets correctly gitignored (`.jks`, `credentials.json`, `.env`).

---

## 1. 🔴 Font + image payload — the biggest UX cost

**Problem.** Slow first paint, especially on SA mobile networks.
**Evidence.**
- `churpay-web/public/assets/fonts/` = **15 MB across 22 TTF files** (all 20 Codec Pro weights + italics). Zero WOFF2.
- `churpay-web/public/assets/marketing/churpay-hero-member.png` = **6.4 MB** (also committed in `dist/`).
- ~20 PNG screenshots at 400–650 KB each in `public/assets/screenshots` & `public/images/churpay`.

**Fix — fonts.**
1. Convert the *used* weights to WOFF2 (and keep one TTF fallback only if you must support ancient browsers). Weights actually referenced in `styles.css`: **400 (×5), 500 (×16), 600 (×32), 700 (×82), 800 (×124), 900 (×42)**; weights 100/200/300/950 are 2–3 uses each → remap to the nearest kept weight.
   - **Keep set (5):** Regular→400, News→500, Bold→700, ExtraBold→800, Heavy→900. (No native 600 file exists — map `font-weight:600` to Bold/700 or News/500; pick one and update those rules.)
   - **Drop:** Thin, ExtraLight, Light, Ultra, Fat, UltraBlack, and **all italics** unless `font-style:italic` is actually used (grep `font-style: italic` first; it's rare — synthesize or drop).
2. Generate WOFF2:
   ```bash
   # via fonttools (pip install fonttools brotli)
   for w in Regular News Bold ExtraBold Heavy; do
     fonttools ttLib.woff2 compress public/assets/fonts/CodecPro-$w.ttf
   done
   ```
3. Rewrite `@font-face` in `styles.css` to `src: url("/assets/fonts/CodecPro-Bold.woff2") format("woff2")` with `font-display:swap` (already set). One `@font-face` per kept weight.
4. Preload the two hero weights in `index.html`:
   `<link rel="preload" href="/assets/fonts/CodecPro-ExtraBold.woff2" as="font" type="font/woff2" crossorigin>`

**Fix — images.**
1. Hero → responsive WebP/AVIF, target **< 200 KB**, with `<picture>` + width-descriptor `srcset`; add `width`/`height` to prevent CLS; `loading="eager"` only for the hero, `lazy` for everything below the fold.
2. Batch-convert screenshots:
   ```bash
   for f in public/assets/screenshots/*.png; do cwebp -q 80 "$f" -o "${f%.png}.webp"; done
   ```
   Reference `.webp` with PNG fallback via `<picture>`.

**Acceptance.** `public/assets/fonts` ≤ ~1.5 MB; hero ≤ 200 KB; Lighthouse "Largest Contentful Paint" and "Properly size images" pass; no visual regression in type weights.

---

## 2. 🔴 `dist/` committed to git

**Problem.** Build artifacts tracked: **64 files in `churpay-web/dist/`**, a stale duplicate of `public/` (e.g. the 6.4 MB hero is committed twice). Total tracked image/font/video weight ≈ **77 MB**. Causes merge noise and risk of serving stale builds.
**Fix.**
```bash
git rm -r --cached churpay-web/dist
echo "churpay-web/dist/" >> .gitignore
```
Build in CI/host (Netlify/Vercel/whatever deploys this) instead of committing. Verify the deploy pipeline builds from source.
**Acceptance.** `git ls-files churpay-web/dist | wc -l` = 0; deploy still works.

---

## 3. 🔴 Brand inconsistency — no canonical mark

**Problem.** There are **13+ logo variants**: `churpay-mark`, `churpay-mark-white`, `churpay-logo`, `churpay-logo-light`, `churpay-logo-500x250` — each in SVG **and** PNG, duplicated across `public/` and `dist/`. Plus orphaned Vessel assets (`icon-vessel.png`, `churpay-vessel-brand-identity.pdf`) from a superseded direction.
**Canonical mark (decided 2026-05-29): the teal stacked-bars mark** — the one live in the nav. Source: `churpay-web/public/assets/brand/churpay-mark.svg` (icon) + `churpay-logo.png` (lockup). The Vessel open-C is **superseded — delete those assets.**
**Fix.**
1. ~~Decide the canonical mark.~~ Done: stacked-bars.
2. Produce one master SVG set: `churpay-mark.svg` (icon), `churpay-mark-white.svg`, `churpay-logo.svg` (lockup), `churpay-logo-light.svg`. Delete the rest (incl. raster `500x250`, redundant PNGs — derive PNGs only where SVG isn't supported, e.g. favicons/social).
3. Single import path; update `MarketingNav` (`App.jsx:266`) and `VesselSiteFooter` (`App.jsx:696`).
4. Document in a short `brand/README.md`: which file, which background, min sizes, clear-space.
**Acceptance.** One logo source of truth; nav/footer/modals/app icon all use it; orphaned variants deleted.

---

## 4. 🔴 Enforce design tokens

**Problem.** `churpay-web/src/styles.css` is **15,675 lines** with **870 hardcoded hex colors vs 767 `var(--…)` references** (~53% un-tokenized). This is the root cause of brand drift between pages and the reason the projects page felt "off-brand."
**Fix.**
1. Audit the 870 hex values; collapse near-duplicates into the existing `:root` palette (`--cp-teal #09a895`, `--cp-text`, `--cp-muted #5f7189`, `--cp-border #dbe5f2`, etc.). Add the few missing tokens (`--teal-ink #057264`, `--teal-wash #eafaf7`, `--paper #f6f9fc`, radii).
2. Replace raw hex in rules with tokens.
3. Add a Stylelint rule `color-no-hex` (allow only inside the `:root`/token block) to prevent regressions.
4. Consider splitting `styles.css` into `tokens.css` + per-area files imported by Vite.
**Acceptance.** Hardcoded hex outside the token block trends toward 0; Stylelint passes in CI.

---

## 5. 🟠 Empty / loading / error states

**Problem.** Data-driven pages fall back to a full-height blank void + one line (confirmed on `/projects`: *"We could not load projects right now."*). No skeletons, no retry, no branded empty state.
**Fix.** Create reusable `<PageState variant="loading|empty|error" />`:
- **loading:** skeleton shimmer matching the real layout (carousel block + 6 card placeholders for projects).
- **empty:** Churpay stacked-bars mark + headline + sub + primary action (e.g. "Browse all churches").
- **error:** icon + message + **Retry** button that re-runs the fetch.
Apply to `ProjectsPage`, `EventsPage`, member portal lists. Tie into the projects redesign ([PROJECTS_REDESIGN_SPEC.md](churpay-web/PROJECTS_REDESIGN_SPEC.md)).
**Acceptance.** No raw white-void state anywhere; error states offer retry.

---

## 6. 🟠 Break up the monoliths

**Problem.** Single-file giants hurt maintainability, review safety (money path!), and bundle size.
- Mobile **`App.js` = 24,227 lines** (root Expo app, one file).
- API **`routes.payments.js` = 44,267 lines / 277 handlers**.
- Web `App.jsx` 5,548 · `MemberPortalPage.jsx` 3,317 · `styles.css` 15,675.
**Fix (incremental, low-risk).**
- **Web:** extract each `*Page` component into `src/pages/<Name>.jsx`; convert routes to `React.lazy` + `Suspense` for code-splitting. Extract shared bits (`MarketingNav`, `VesselSiteFooter`, project/event cards) into `src/components/`.
- **API:** split `routes.payments.js` by domain — `payments/intents.js`, `payments/webhooks.js`, `payments/payouts.js`, `payments/refunds.js`, mounted by a thin `routes.payments.js`. Land behind tests (you have 17 integration tests — add payment-path coverage first).
- **Mobile:** carve `App.js` into screen modules + a navigator; do it screen-by-screen.
**Acceptance.** No single source file > ~1,500 lines; web bundle code-split per route; tests green throughout.

---

## 7. 🟠 Security headers

**Problem.** CORS + rate limiting are good, but no `helmet`/CSP/HSTS observed in `index.js`.
**Fix.** `npm i helmet` then in `churpay-api/src/index.js` before routes:
```js
import helmet from "helmet";
app.use(helmet({ contentSecurityPolicy: { directives: { /* allow self + Paystack + GA + asset CDN */ } } }));
```
Set a real CSP (script/style/img/connect-src for Paystack, GA `G-6G183QD42S`, fonts). Enable HSTS in production.
**Acceptance.** securityheaders.com grade A; CSP doesn't break Paystack checkout or GA.

---

## 8. 🟠 Frontend & mobile tests

**Problem.** 17 API integration tests exist; **0 web/mobile tests**. Playwright MCP is already wired.
**Fix.** Add Playwright smoke tests for the critical web journeys: load `/`, `/projects`, `/events`, complete a giving flow (test mode), member sign-in. Add a couple of component tests for the new modals. For mobile, add Jest + React Native Testing Library on the giving + auth screens.
**Acceptance.** CI runs web smoke tests; giving flow covered end-to-end.

---

## 9. 🟡 Repo hygiene

**Problem.** Root holds **18 loose HTML mockups**, **22 root docs/binaries** (`.docx/.pptx/.xlsx/.pdf/.png`), **10 `.jks` keystore backups** (`@mzizim__churpay-demo*.jks`), and a `~$…xlsx` lock file. (Secrets are gitignored — good — but the old keystores shouldn't live in the working tree.)
**Fix.** `mockups/` for the HTML prototypes, `docs/` for strategy docs, move keystores to a secure store outside the repo, delete the `~$` temp file. Keeps the root legible.
**Acceptance.** Root contains only project dirs + config; mockups/docs organized.

---

## 10. 🟡 Minor cleanups
- 17 inline `style={{}}` in `App.jsx` → move to classes/tokens.
- 22 `console.log/debug` in `churpay-api/src` → gate behind a logger/log level.
- 7 `TODO/FIXME` markers → triage into issues.

---

## Recommended sequencing
1. **#1 fonts + hero image** (biggest user-facing win, low risk)
2. **#2 dist gitignore** (quick, unblocks repo)
3. **#3 brand consolidation** + **#4 tokens** (design foundation for everything after)
4. **#5 empty/error states** (ship with the projects redesign)
5. **#7 helmet** (quick security win)
6. **#6 monolith splits** + **#8 tests** (ongoing)
7. **#9–10 hygiene**

## Follow-ups I recommend (not yet done)
- **Giving/checkout flow audit** — `give.html` + the 277 payment handlers; this is the revenue path and deserves its own focused review.

---

# Mobile app deep-dive (Expo / React Native)

Root Expo app. Stack: **Expo ~54, React Native 0.81.5, React 19.1, React Navigation 6** (native-stack + bottom-tabs). 74 deps.

## ✅ Strengths (don't regress)
- **Modern, current stack** — no upgrade debt on Expo/RN/React.
- **Tokens & dark mode done right** — `src/components/ui/theme.js` reads a `brand/brand.js` palette (light + dark via `useColorScheme`), spacing, radius, typography. Only **55 hardcoded hex** vs **1,105 theme refs** in App.js — far better than web.
- **Secure token storage** — `expo-secure-store` + biometric (`expo-local-authentication`) is the primary path (`src/api.js`); AsyncStorage tokens are purged once a secure write succeeds.
- **Reusable state components exist** — `ErrorBanner`, `EmptyStateCard`, `LoadingCards`, `AuthField`, etc. (the empty/loading/error pattern web is missing).
- Configurable API base (`EXPO_PUBLIC_API_BASE_URL`, defaults to prod, normalized).

## 🔴 M1 — `App.js` is a 24,227-line monolith
**Evidence.** One file holds **71 components** and **399 `useState`** / **94 `useEffect`**. Individual screen components are enormous:
`AdminCheckInsScreen` **~4,779 lines**, `ChurchLifeScreen` **~3,775**, `ProfileScreen` ~1,252, `GiveScreen` ~1,148, `ConfirmScreen` ~1,014, `AdminTransactionsScreen` ~560+.
**Why it hurts.** Unreviewable diffs on the money path, slow Metro builds, merge conflicts, no lazy-loading.
**Fix.** Move each `*Screen` to `src/screens/<Name>.js` (a `src/screens/` already exists — `PastorScreens.js` — extend the pattern). Extract shared primitives (icons, headings, fields, cards) to `src/components/`. Target no component > ~400 lines; no file > ~1,500.
**Acceptance.** `App.js` becomes a thin shell (providers + navigator); each screen in its own module; build + smoke test green.

## 🔴 M2 — State sprawl, no app-level state management
**Evidence.** 399 `useState` across the tree; only `AuthContext` for shared state → heavy prop-drilling and re-render churn.
**Fix.** Introduce a lightweight store (Zustand or React Query for server state). Move server data (church, funds, transactions, profile) to **React Query** for caching/retry/loading out of the box; keep UI-only state local. Memoize list rows.
**Acceptance.** Server data flows through a query cache; prop-drilling depth drops; fewer redundant fetches.

## 🔴 M3 — 1,487 inline `style={{}}`, 1 `StyleSheet.create`
**Evidence.** `grep style={{ App.js` = **1,487**; `StyleSheet.create` = **1**.
**Why it hurts.** New style objects every render → GC pressure + broken memoization → jank on low-end Android (common in SA market).
**Fix.** Hoist static styles into `StyleSheet.create` (or a `makeStyles(theme)` factory memoized per theme). Keep only truly dynamic values inline.
**Acceptance.** Inline style objects reduced ~80%+; measurable scroll/interaction smoothness on a low-end device.

## 🔴 M4 — No error boundary, no crash reporting
**Evidence.** Zero `componentDidCatch`/`ErrorBoundary` anywhere; no Sentry/Bugsnag/Crashlytics in deps.
**Why it hurts.** A single render throw white-screens the whole app; production crashes are invisible — unacceptable for a payments app.
**Fix.** Wrap the navigator in a top-level `ErrorBoundary` (branded fallback + "Try again"); add **Sentry** (`@sentry/react-native`) with release tracking and a privacy-safe scrubber (never log amounts/tokens/PII).
**Acceptance.** Forced render error shows the fallback, not a white screen; crashes appear in Sentry with stack + release.

## 🟠 M5 — Accessibility is essentially absent
**Evidence.** **6** `accessibilityLabel/Role/Hint` for **239** `TouchableOpacity/Pressable` (~97% unlabeled).
**Fix.** Add `accessibilityRole="button"` + `accessibilityLabel` to every touchable (icon-only buttons especially); label inputs; ensure dynamic-type / large-font support. Make this part of the screen-extraction pass.
**Acceptance.** VoiceOver/TalkBack can name and operate every control on the giving + auth flows.

## 🟠 M6 — Harden the AsyncStorage token fallback
**Evidence.** When a SecureStore write fails, `src/api.js` falls back to `AsyncStorage.setItem(TOKEN_KEY, …)` — JWT in plaintext.
**Fix.** On secure-store failure, prefer to fail closed (force re-auth) rather than persist a plaintext token; if a fallback is required, scope it to short-lived tokens and document the threat model.
**Acceptance.** No long-lived JWT persists unencrypted on any device path.

## 🟠 M7 — Zero mobile tests
**Evidence.** 0 `.test/.spec` files outside `churpay-api`.
**Fix.** Jest + React Native Testing Library on giving, confirm, and auth; a Detox/Maestro smoke for the give→confirm→receipt journey.
**Acceptance.** CI runs mobile unit tests; the giving happy-path is covered.

## 🟡 M8 — Minor
- 14 `console.*` in `App.js` → gate behind `__DEV__`/logger.
- Consolidate `config/api.js` + `src/api.js` base-URL logic (two places normalize the same thing).

## Mobile sequencing
1. **M4 error boundary + Sentry** (fast, high safety) → 2. **M1 screen extraction** (unblocks everything) → 3. **M3 StyleSheet** + **M5 a11y** (do during extraction, per screen) → 4. **M2 React Query** → 5. **M7 tests** → 6. **M6/M8**.

## Resolved decisions
- **Canonical logo (2026-05-29):** the teal **stacked-bars mark** (live nav). The Vessel open-C is superseded; #3 covers deleting its assets and consolidating variants.

---

# Giving / checkout flow audit

Revenue path audited: `churpay-api/public/give.html`, `churpay-api/src/routes.public.js`, `churpay-api/src/routes.payments.js`, Paystack gateway/webhooks, and existing payment tests.

## ✅ Strong foundations (do not regress)
- **Paystack webhooks are signed and inboxed.** `/webhooks/paystack` requires `x-paystack-signature`, stores the raw body in the webhook inbox, then verifies via HMAC SHA-512 in `paystack-gateway.js`.
- **Payment completion is idempotent.** `apply-payment-event.js` records provider events with unique indexes on provider event id and payload hash before mutating intents/transactions.
- **Amount mismatch protection exists.** `applyPaymentEvent` compares provider gross amount against `payment_intents.amount_gross` before marking a payment paid.
- **Project Paystack checkout carries metadata.** Public project giving sends `projectId/projectSlug` and stores them in `payment_intents.metadata` plus Paystack metadata.

## 🔴 G1 — Public cash giving can inflate project totals before admin confirmation
**Evidence.** `/api/public/give/cash-givings` creates a `payment_intents` row with `status='PREPARED'`, then immediately inserts a `transactions` row with provider `cash`. Public project totals count cash transactions as paid via the fallback in `routes.public.js` project CTEs. The checkout form also posts `projectId/projectSlug` to the cash endpoint, but that endpoint ignores them.
**Why it matters.** A visitor can record an unverified cash pledge and it may appear in raised totals because the transaction exists before admin confirmation. For project giving, the cash record also loses project-specific context.
**Fix.** Choose one policy:
- Safer quick fix: remove/hide `Cash (record only)` from public project checkout and keep it for general giving only.
- Stronger fix: make public cash a prepared intent only; do **not** insert into `transactions` until admin confirms. Add project validation + metadata to the prepared intent if cash is allowed for projects.
**Acceptance.** Unconfirmed cash never changes public raised totals. Project cash is either blocked clearly or preserved through confirmation with project metadata.

## 🔴 G2 — Project raised totals are fund-based, not project-payment based
**Evidence.** Public project CTEs join `transactions` to `church_projects` by `church_id` + `fund_id`. They do not require `payment_intents.metadata.projectId` to match the project. This means every paid transaction to the same fund counts toward every project linked to that fund.
**Why it matters.** It works only if a fund is dedicated to exactly one project. If a church reuses a fund, public progress and giver counts become wrong.
**Fix.** Add a durable project attribution field:
- Add `project_id uuid null references church_projects(id)` to `payment_intents` and/or `transactions`.
- Backfill from `payment_intents.metadata->>'projectId'`.
- Update project raised CTEs to prefer explicit `project_id`; fall back to fund-only only for legacy rows if there is one project per fund.
**Acceptance.** Two projects sharing one fund do not share progress unless explicitly configured to do so.

## 🟠 G3 — Paystack checkout uses a default email when donors omit email
**Evidence.** Public checkout treats email as optional, but `paystack-gateway.js` requires an email and falls back to `PAYSTACK_DEFAULT_CUSTOMER_EMAIL` when none is supplied.
**Why it matters.** Anonymous/no-email donors may be grouped under one Paystack customer email, which can pollute customer records, receipts, and authorization reuse.
**Fix.** Make email required for Paystack/card/EFT checkout, or create a deliberate non-reusable reference email strategy with no saved authorization reuse. Keep email optional only for cash/manual flows.
**Acceptance.** A Paystack transaction is never initialized with a shared default customer email for real donor payments.

## 🟠 G4 — Project checkout share URL can drop the project
**Evidence.** `/api/public/give/context` returns `webLink` as `/g/:joinCode?fund=...` and does not include `project=...` even when a project is selected.
**Why it matters.** Any client using `context.data.webLink` for share/open-in-app flows can send donors back to general fund giving instead of the selected project.
**Fix.** Include `project=<slug>` and `amount=<amount>` when present:
`/g/:joinCode?fund=:fundCode&project=:projectSlug&amount=:suggestedAmount`.
**Acceptance.** Copy/share/open links from project checkout preserve the project context.

## 🟠 G5 — Public checkout is protected only by the global limiter
**Evidence.** `index.js` applies a global limiter of 300 requests / 15 minutes by default. There is no stricter route limiter on `/api/public/give/payment-intents` or `/api/public/give/cash-givings`.
**Why it matters.** These endpoints can create Paystack checkout sessions, prepared cash records, donor records, and staff notifications. The global limiter is broad and may be too generous for unauthenticated money-path writes.
**Fix.** Add a narrow limiter for public giving writes, keyed by IP + join code, for example 20-40 attempts / 15 minutes. Consider lightweight bot protection only after measuring false positives.
**Acceptance.** Repeated public checkout/cash submissions throttle independently without affecting normal browsing.

## 🟠 G6 — Tests do not cover the revenue edge cases
**Evidence.** `tests/public-give.integration.test.mjs` covers public context and basic payment intent creation only. It does not cover project giving, anonymous/no-email Paystack, public cash confirmation behavior, share links preserving projects, or Paystack webhook replay.
**Fix.** Add focused integration tests:
- Project context returns project, fund, gallery data, and `webLink` includes project.
- Project Paystack intent stores `project_id` or metadata and sends it to the gateway.
- Anonymous/no-email Paystack path is either rejected or uses the approved email policy.
- Public cash does not create a paid transaction until admin confirmation.
- Paystack webhook fixture marks one intent paid, creates exactly one transaction, and replay creates no duplicate.
**Acceptance.** These tests fail on the current edge cases and pass after the fixes above.

## 🟡 G7 — Checkout UI still has legacy project-detail surface
**Evidence.** `give.html` still includes `#projectDetails` and renders full project story text beside the payment form.
**Why it matters.** The user already wants the clean selector-style giving flow and not a second project-detail page inside checkout.
**Fix.** Keep project imagery/summary only where it supports confidence. Remove the full `Project details` block from `give.html`; detail reading belongs on `/projects` modal/page before checkout.
**Acceptance.** Project checkout shows the form plus compact project identity/gallery, with no full project-details block.

## Giving sequencing
1. **G1 cash/project safety** — prevents inflated totals.
2. **G2 durable project attribution** — makes project reporting correct long-term.
3. **G3 Paystack email policy** — avoids payment/customer data pollution.
4. **G4 share URL preservation** — small fix, prevents donors landing in the wrong context.
5. **G5 stricter public write limiter** — abuse protection.
6. **G6 tests** — lock the revenue path.
7. **G7 checkout UI cleanup** — align with the selector design.
