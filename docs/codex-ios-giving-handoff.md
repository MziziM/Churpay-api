# iOS → web giving handoff — churpay-web implementation — Codex brief (2026-07-09)

## Problem
iOS members are sent to the public giving page (`churpay.com/g/<joinCode>`) for Apple compliance, arrive anonymous, and must retype their name/phone/email. Their gifts come back as hand-typed payers that don't reliably link to statements or 18A certificates.

## Backend + app (already shipped by Claude — commit pending deploy)
- `POST /api/external-giving/handoff` (authed, app calls it): returns `{ token, expiresInSeconds: 600 }` — signed JWT, 10-min TTL, carries only member/church ids.
- `GET /api/public/give/handoff-context?token=<t>`: exchanges the token for `{ prefill: { name, email, phone }, churchJoinCode }`. 404 when expired/invalid.
- `POST /api/public/give/payment-intents` now accepts `handoffToken`; when valid it overrides payer identity from the member record server-side, sets `payer_type='member'`, and stamps `metadata.handoffMemberId` (same-church only). Client-typed values are ignored for identity when the token is valid.
- App (App.js): appends `?s=<token>` to the public giving URL for signed-in members; falls back silently to the plain URL.

## churpay-web work (this brief) — src/App.jsx `/g/:joinCode` flow
1. On load, read `s` from the query string. If present, call `GET /api/public/give/handoff-context?token=<s>`.
   - 200 → store `{ prefill, token }` in state.
   - 404/error → ignore silently; behave exactly as today. Never show an error for a stale token.
2. When prefill is present:
   - Show a member chip above the form (see mockup `ios_giving_handoff_mockup` in session / screenshot): avatar initials, "Giving as <name>", subline "Linked to your member record · Not you?".
   - "Not you?" clears the prefill + token and reveals the normal details fields.
   - Hide the name/phone/email inputs (values submitted from prefill); keep fund/amount/frequency as-is.
   - Sanity check: if `churchJoinCode` from the exchange ≠ the page's joinCode, ignore the prefill entirely.
3. Submit: include `handoffToken: s` in the `POST /api/public/give/payment-intents` body (only while prefill is active). The server re-verifies — the client values are display-only.
4. Anonymous toggle: if the giver picks anonymous, drop the token from the request (server ignores it for anonymous anyway).
5. Style with the existing giving-page components/tokens — teal chip background `#f0fdf9`, border `#99f6e4`, per the mockup. No new palette.

## QA
- URL with valid `s`: chip renders, details fields hidden, gift posts with `payer_type='member'` and `metadata.handoffMemberId` set (verify in intent record).
- Expired/garbage `s`: identical to no-param page, no console errors.
- "Not you?" → full form, submit posts without handoffToken.
- Cross-church token (member of church A on church B's page): prefill ignored.
- Anonymous gift with token present: posts as anonymous, no member link.
