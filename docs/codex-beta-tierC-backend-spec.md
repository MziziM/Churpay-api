# Codex spec — Tier C (backend: refunds, tickets, notes, search) ✅ DONE 2026-06-26

> Shipped & deployed. `src/payment-refunds.js` exports `requestTransactionRefund` (gateway,
> executes) and `recordTransactionRefundRequest` (no gateway, request-only). Routes verified:
> admin execute `routes.payments.js:43594` (`requireStaff` + portal-tab + `requireAdvancedFinanceFeature`,
> serves both `/payments/...` and `/admin/dashboard/...` paths); super execute
> `routes.super.js:7328` (`requireSuperOwner`); request-only `routes.super.js:7393`
> (`requireSuperAdmin` → recorder, no money). Tickets/notes routes `routes.super.js:7453-7785`;
> search `routes.super.js:7789/7852`. Migrations `20260626_0900__support_tickets.sql`,
> `20260626_0910__support_notes.sql` applied in prod. Beta UIs wired; support notes/queue now
> server-backed. Security boundary confirmed (support cannot reach the gateway). Verified against
> the working tree.

Status 2026-06-25. Final tier of the beta-portals audit. Unlike A/B this needs **backend
routes + migrations**. The good news: most of it generalizes code that already exists — do not
reinvent. Read the cited handlers before writing. Keep Classic + beta frontends working; the
admin beta already ships a disabled refund placeholder (Tier B) waiting for C1.

Provider reality: `gateway.refund()` is fully implemented for **Paystack**
(`src/payments/paystack-gateway.js:674`) and is a stub/throw for PayFast/Ozow/Peach
(`payfast-gateway.js:404`, `ozow-gateway.js:30`, `peach-gateway.js:30`). So **automated refunds
only work for Paystack-connected churches**; for others the route must record a
`needs_admin_follow_up` refund record and return a clear "manual refund required" result rather
than erroring. Mirror the existing fallback in `requestChurchEventTicketRefund`.

---

## C1 — General transaction refunds (the #1 audit gap)

### What already exists (reuse, don't rebuild)
- **Gateway call:** `PaymentGatewayFactory.get(churchId)` → `gateway.refund({ transaction, amount,
  currency, reason, merchantNote, customerNote })` → `{ ok, provider, refundId, refundReference,
  status, amount, currency }`. `transaction` = the payment's provider ref / `mPaymentId`.
- **Reference implementation:** `requestChurchEventTicketRefund` (`src/routes.payments.js:12290`)
  does exactly the flow we want, scoped to event tickets: call gateway, store a refund record in
  `payment_intents.metadata`, handle the failure path as `needs_admin_follow_up`. **Generalize
  this** into a reusable `requestTransactionRefund({ paymentIntentId, churchId, amount, reason,
  actor })`.
- **Status surfacing:** the transactions list already derives `REFUND_REQUESTED / REFUNDED /
  REFUND_FAILED` from metadata via `TX_REFUND_JSON_SQL` / `TX_STATUS_EXPR`
  (`src/routes.payments.js:9356-9364`) — but it only reads the `eventTicketRefund` key.
- **Audit + roles:** `super_audit_logs` table and the `super_admin_credentials.super_role in
  ('OWNER','SUPPORT')` constraint already exist
  (`migrations/20260525_1200__super_support_roles_and_audit.sql`).

### Backend work
1. **Generalize the refund record key.** Write general refunds under
   `payment_intents.metadata->'refund'` (shape identical to the event-ticket record:
   `{ requestedAt, requestedBy, actorRole, amount, reason, ok, status, refundId, refundReference,
   provider, error?, code? }`).
2. **Update `TX_REFUND_JSON_SQL`** (`routes.payments.js:9357`) to coalesce **both** keys so either
   surfaces a refund status:
   `coalesce(pi.metadata,'{}'::jsonb)->'refund'` OR `->'eventTicketRefund'` (prefer `refund`
   when present). Keep the existing `requestedAt`/`ok`/`status` casing logic in `TX_STATUS_EXPR`.
3. **Extract `requestTransactionRefund(...)`** from `requestChurchEventTicketRefund`: look up the
   `payment_intents` row by id (scoped to `churchId`), guard against double-refund (existing
   `metadata->'refund'`), compute amount (default full `amountGross`/`amount`, allow partial),
   call `gateway.refund`, persist the record, return a normalized result. Reuse the exact
   metadata `update … jsonb_build_object('refund', $2::jsonb)` write pattern.
4. **Routes (all guarded; all write `super_audit_logs` / church audit on success AND failure):**
   - **Church admin (admin beta initiates):**
     `POST /api/payments/transactions/:id/refund` — guard `requireChurch` + finance permission
     (match how other money endpoints in `routes.payments.js` are guarded, e.g.
     `requireChurchPlusFinanceFeature` / operations access). Refunds only the church's own tx.
   - **Super owner (platform oversight):**
     `POST /api/super/transactions/:id/refund` — guard **`requireSuperOwner`**. Can refund any
     church's tx. Write `super_audit_logs` (action `refund.execute`, target_type
     `payment_intent`, target_id, church_id, actor_email/role, ip/ua, metadata = amount+reason).
   - **Support (request only — MUST NOT move money):**
     `POST /api/super/transactions/:id/refund-request` — guard allows `SUPPORT` role; this does
     **not** call the gateway. It records a `refund` metadata entry with `status:'requested',
     ok:false, requestedBy:<support email>` and audit action `refund.request`, so an owner/admin
     can execute it. Enforce the no-money-movement rule server-side, not just in the UI.
5. **Request body:** `{ amount? (default full), reason (required) }`. Validate amount ≤ original,
   reason non-empty. Idempotency: if `metadata->'refund'.refundId` already set, return the
   existing record with `skipped:true` (mirror the event-ticket guard at lines 12303-12311).

### Frontend wiring (after backend lands)
- Admin beta: enable the disabled refund placeholder (Tier B) — per-row "Refund" action on the
  transactions table → `POST /api/payments/transactions/:id/refund` with an amount+reason dialog
  (reuse `formModal`); the `REFUND_*` status filter already exists.
- Super beta: refund action in the Money/Transactions view → `POST /api/super/transactions/:id/refund`.
- Support beta: "Request refund" action → `…/refund-request` (clearly labelled as a request, not
  an execution).

---

## C2 — Support: server-backed tickets + assignment

Today the support queue is **synthesized** from onboarding rows + payout anomalies; owner/Mine/
assignment are faked (`super/support-beta.html` `renderQueue`/`spMineList`).

- **Migration:** new `support_tickets` table — `id uuid pk, church_id uuid, subject text, body
  text, status text check (status in ('OPEN','PENDING','RESOLVED','CLOSED')) default 'OPEN',
  priority text check (in ('LOW','NORMAL','HIGH','URGENT')) default 'NORMAL', assignee_email text,
  created_by text, source text, created_at, updated_at`. Indexes on `(status, created_at desc)`,
  `(lower(assignee_email), status)`, `(church_id, created_at desc)`. Optionally a
  `support_ticket_events` table for the activity/audit trail (or reuse `super_audit_logs` with
  target_type `support_ticket`).
- **Routes (support role allowed):** `GET /api/super/tickets` (filters: status, assignee=me,
  church, search), `POST /api/super/tickets`, `PATCH /api/super/tickets/:id` (status, priority,
  assignee). Audit each write.
- **Frontend:** replace the synthesized queue with real ticket data; "Mine" = `assignee_email =
  current support user`; "Resolved" = `status in (RESOLVED, CLOSED)`. Keep deriving suggested
  tickets from anomalies as an optional "create ticket from anomaly" affordance, not the source.

## C3 — Support: server-backed internal notes (replace localStorage)

Notes currently persist to `localStorage` only (`super/support-beta.html:731-732`
`readNotes`/`writeNotes`, `saveNote` :739) — per-browser, no shared audit trail.

- **Migration:** `support_notes` — `id uuid pk, target_type text (e.g. 'church'|'ticket'|
  'payment_intent'), target_id text, church_id uuid, author_email text, body text, created_at`.
  Index `(target_type, target_id, created_at desc)`.
- **Routes (support role allowed):** `GET /api/super/notes?targetType=&targetId=`,
  `POST /api/super/notes`. Audit creates.
- **Frontend:** repoint `readNotes`/`writeNotes`/`saveNote` to the endpoints; drop the
  `localStorage` path and the "saved in this browser" copy.

## C4 — Global donor + transaction search

Support search only queries churches today. Members table exists; no global search endpoint.

- **Routes (support role allowed; read-only):**
  - `GET /api/super/search/donors?q=` — search `members` by name/email/phone (use existing member
    query patterns, e.g. `src/messaging-router.js:loadMember`/the church member queries). Return
    member + their church + lifetime giving summary. Paginate.
  - `GET /api/super/search/transactions?q=` — lookup by reference / `mPaymentId` / amount / date,
    reusing the `TX_*` SQL building blocks in `routes.payments.js`. Respect support role scoping.
- **Frontend:** wire the support global search box to these; add donor and transaction result
  sections alongside the existing church results. Add row drill-down where missing.

---

## Role boundaries (enforce server-side, per `codex-super-support-beta-handoff.md`)
- `SUPPORT` can: view, approve/reject FICA onboarding, manage tickets/notes, search donors/tx,
  **request** a refund. SUPPORT **cannot**: execute refunds / move money, view company
  income/fees, change platform settings, delete records. Enforce in the route guards, not just UI.
- `OWNER` (`requireSuperOwner`): executes refunds, all settings/legal/jobs writes.
- Church admin: executes refunds for **its own** church only.

## Migrations
Follow the existing naming convention `migrations/YYYYMMDD_HHMM__<name>.sql` (idempotent
`create table if not exists` / `add column if not exists`, plus indexes), like
`20260525_1200__super_support_roles_and_audit.sql`. One migration per feature
(`*__support_tickets.sql`, `*__support_notes.sql`). No table needed for C1 (metadata-based) or C4.

## Acceptance / verification
- C1: Paystack-church refund round-trips (gateway called, `metadata.refund` written, tx shows
  `REFUND_REQUESTED`→`REFUNDED`); non-Paystack church records `needs_admin_follow_up` and returns
  a clear manual-refund message; double-refund returns `skipped`; SUPPORT hitting the execute
  route is rejected; every path writes an audit row.
- C2/C3: tickets and notes persist server-side, survive a different browser/device, appear in
  `super_audit_logs` / events.
- C4: donor lookup by email/phone and tx lookup by reference return correct scoped results.
- All four beta pages still return 200 with no console errors; Classic untouched.
- Role enforcement covered by tests (SUPPORT cannot execute a refund; church admin cannot refund
  another church's tx).
