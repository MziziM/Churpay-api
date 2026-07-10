# Project Shop — fundraising merchandise on projects — build spec (2026-07-10)

> **Status 2026-07-10:** P1 (migration, public shop-context/shop-orders/tracking endpoints,
> admin CRUD + orders + status actions, webhook PAID + stock decrement) and P2 (beta
> Projects → Shop panel; classic Projects → shop orders card) are BUILT. P3 (churpay-web
> public shop + /o/:ref tracking page) is Codex's — see "Public UI" below; the shop-context /
> shop-orders / orders endpoints are live contracts. WhatsApp templates (shop_order_paid/
> ready/shipped) still need Twilio console registration before notifications send — until
> then buyers rely on the tracking link returned at checkout. P4 (app card, pickup QR,
> merch-desk scan) not started.

Churches sell fundraising merch (t-shirts, hoodies, anything) through a project. Every sale
fills the project target. Buyers can be anyone — member, other church, stranger — and track
orders on the web with WhatsApp/SMS updates. The app stays uncluttered. Mockups shown in
session: `project_fundraising_shop_mockup`, `project_shop_admin_and_fees`,
`member_app_my_orders_mockup`, `order_tracking_no_app_paxi`, `project_shop_build_map`.

## Locked strategy decisions
- **Platform fee = same as giving.** No new billing logic; pricing computed by the existing
  pricing-preview engine. (Future option, do not build now: per-transaction fee cap for
  big-ticket items — avoid promising raw percentages in marketing.)
- **Default pricing = fees baked into the price.** Item editor computes "project receives"
  live and suggests a price from unit cost + fees + margin. Optional per-item toggle:
  buyer covers fees on top (mirrors the giving fee-bearer concept).
- **Sales are NOT donations.** Transactions tagged `PROJECT_SHOP_SALE`: count toward
  project raised + money in; excluded from donor records, giving statements, and 18A/IT3(d)
  everywhere. Grep-able rule: every donor/18A query must exclude this source.
- **VAT out of scope for v1**; help copy notes the shop is not for VAT-registered trading.

## Schema (one migration)
```sql
create table project_items (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id),
  project_id uuid not null references church_projects(id),
  name text not null,                       -- 120
  description text,                         -- 500
  photo_url text,
  price numeric(12,2) not null check (price > 0),
  unit_cost numeric(12,2),                  -- optional, for profit display
  fee_bearer text not null default 'BAKED', -- BAKED | BUYER
  variants jsonb not null default '[]',     -- [{key:'M', label:'M', stock: 20|null}]
  fulfilment jsonb not null default '["COLLECT"]', -- COLLECT | PAXI | COURIER
  collect_note text,                        -- "Sundays after service"
  status text not null default 'ACTIVE',    -- ACTIVE | ARCHIVED
  sort_order int not null default 0,
  created_by uuid, updated_by uuid,
  created_at timestamptz default now(), updated_at timestamptz default now()
);

create table project_orders (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id),
  project_id uuid not null,
  item_id uuid not null references project_items(id),
  order_ref text not null,                  -- short public code, e.g. 7K2M (unique per church)
  payment_intent_id uuid,
  buyer_name text not null, buyer_phone text, buyer_email text,
  member_id uuid,                           -- set via giving-handoff token or member session
  variant_key text, quantity int not null default 1 check (quantity between 1 and 20),
  unit_price numeric(12,2) not null,
  items_total numeric(12,2) not null,
  delivery_method text not null default 'COLLECT',   -- COLLECT | PAXI | COURIER
  delivery_fee numeric(12,2) not null default 0,
  delivery_destination text,                -- "PEP Vereeniging Mall" / address label
  total_due numeric(12,2) not null,         -- items + delivery (+ fees if BUYER bearer)
  status text not null default 'PENDING_PAYMENT',
  -- PENDING_PAYMENT | PAID | READY | SHIPPED | COLLECTED | DELIVERED | REFUNDED | CANCELLED
  tracking_code text,                       -- Paxi/courier reference, pasted by admin
  ready_at timestamptz, shipped_at timestamptz, fulfilled_at timestamptz,
  fulfilled_by uuid, refund_reason text,
  notify_log jsonb not null default '[]',   -- [{event, channel, at}]
  created_at timestamptz default now(), updated_at timestamptz default now(),
  unique (church_id, order_ref)
);
create index on project_orders (church_id, project_id, status);
create index on project_orders (member_id) where member_id is not null;
```
Paxi fee constants (v1): standard R 59.95 / large R 109.95, env-overridable
(`SHOP_PAXI_FEE_STANDARD`, `SHOP_PAXI_FEE_LARGE`). Buyer types their chosen PEP store as
free text + town (no Paxi API exists; keep it a label).

## Money flow
1. `POST /api/public/give/shop-orders` (public) — payload: joinCode, itemId, variantKey, quantity,
   deliveryMethod (+ pepStore when PAXI), buyer {name, phone, email}, optional
   `handoffToken` (reuses giving handoff → member_id + identity override), optional
   anonymous=false always (shop orders are never anonymous).
   - Validates item ACTIVE, variant exists, stock (if tracked) — soft check only.
   - Computes totals with the existing pricing engine (fee bearer from item), plus delivery fee.
   - Creates order PENDING_PAYMENT + payment intent `source='PROJECT_SHOP_SALE'`,
     `metadata: { shopOrderId, orderRef, projectId, itemId, variantKey, quantity }`,
     project_id set so project totals pick it up.
   - Returns `{ orderRef, checkoutUrl, totals }`.
2. **Webhook success** (extend existing payment-success path where PUBLIC_GIVE intents
   finalize): if `metadata.shopOrderId` → order PAID; decrement variant stock atomically
   (`stock = greatest(stock - qty, 0)`; if it hits 0 past demand, push admin notification
   "oversold — refund or source more"); send confirmation WhatsApp/SMS with tracking link.
3. **Refund** = existing payment-refunds rail; on refund success set order REFUNDED and
   restock (+qty when stock tracked).
4. **Books**: PROJECT_SHOP_SALE excluded from: donor upserts, Section 18A/IT3(d) queries,
   giving statements, "giving" stat cards. Included in: project raised totals, workbook
   money-in (ledger account `4150 Project shop sales`), finance pack under a "Project shop"
   line in other income. Fees flow exactly like giving fees.
5. Abandoned PENDING_PAYMENT orders auto-cancel after 24h (existing jobs runner).

## Endpoints
Admin (requireStaff, `requireAdminPortalTabsAny("dashboard","transactions")`):
- `GET  /admin/projects/:projectId/shop` → items + per-item sold counts + orders summary
- `POST /admin/projects/:projectId/items` / `PATCH /admin/project-items/:itemId`
  / `POST /admin/project-items/:itemId/archive`
- `GET  /admin/project-orders?projectId=&status=&search=` (paged)
- `POST /admin/project-orders/:id/ready` → READY + notify ("collect Sunday" / collect_note)
- `POST /admin/project-orders/:id/ship` `{method, trackingCode}` → SHIPPED + notify with code
- `POST /admin/project-orders/:id/fulfil` → COLLECTED/DELIVERED (records fulfilled_by)
- `POST /admin/project-orders/scan` `{pickupToken}` → verify + fulfil (device desks allowed)
- `GET  /admin/project-orders/export.csv?projectId=` → packing list (buyer, item, variant,
  qty, status, destination)
- `POST /admin/project-orders/:id/refund` → wraps existing refund rail
Public:
- `GET /api/public/give/shop-context?joinCode=&project=` → active items (+variants, stock>0 flags,
  fulfilment, prices incl. buyer-fee preview)
- `POST /api/public/give/shop-orders` (above)
- `GET /api/public/orders/:orderRef?c=<joinCode>` → status timeline JSON (no PII beyond
  first name + item; requires ref which is unguessable-enough at 6 chars, plus joinCode)
- Page `churpay.com/o/<orderRef>` (churpay-web) renders the timeline.
Member (requireAuth):
- `GET /member/orders` → this member's orders (member_id or matching phone/email)
- `GET /member/orders/:id/pickup-token` → short-lived signed token rendered as QR
  (same JWT pattern as giving handoff, purpose `order-pickup`, 24h TTL).

## Notifications (existing WhatsApp/Twilio + SMS fallback + consent rules)
Templates (new, via existing template rail):
- `shop_order_paid`: thanks + item + amount + tracking link
- `shop_order_ready`: ready + collect_note
- `shop_order_shipped`: Paxi/courier + tracking code + destination
Each send appended to `notify_log`. Members with the app additionally get the push
notification through the existing notification rail.

## Admin UI — beta portal Shop subtab (P2)
Projects → project detail → **Shop**: item editor (per admin mockup: price, unit cost,
variants ×stock chips, fulfilment toggles, live "project receives / profit" from
pricing-preview, buyer-covers toggle), orders board (status filter chips: To fulfil /
Ready / Collected / Refunded), Ship dialog (method + tracking code + notify), packing-list
export, per-item sold counts. Classic portal: read-only orders list only (no editor) — beta
is the operating surface.

## Public UI — churpay-web (P3, Codex brief to follow from mockups)
- Project page: "Buy & support" section with item cards (photo, price, size chips, stock-out
  states), checkout sheet (variant, qty, fulfilment choice with PEP store field + fee line,
  buyer details — prefilled/hidden when giving-handoff `s=` token present), pay via existing
  checkout.
- `/o/:orderRef` tracking page: timeline (Paid → Ready/Shipped → Collected), Paxi code +
  store + "ID, kept 8 days" note, project attribution footer. No sign-in.

## App — App.js (P4)
- "My orders" card in the Giving tab, rendered only when `GET /member/orders` returns rows.
- Order detail: status, pickup QR (pickup-token), collect note / Paxi code.
- No new tabs. Zero UI for members without orders.

## Edge cases & rules
- Stock race: authoritative decrement on webhook, not checkout; oversell → admin alert, never
  block the payment.
- Multiple items per checkout: v1 = one item per order (qty allowed); cart is v2.
- Refunds: whole-order only in v1.
- POPIA: tracking page shows first name + item only; phone/email never rendered publicly.
- Order ref: 6-char unambiguous alphabet (no 0/O/1/I), unique per church.
- The word "donation" never appears in shop UI or receipts — "purchase / support".

## Phases & rough size
- **P1 backend core** (~1 migration + ~600 lines routes/webhook/notify): Claude.
- **P2 beta Shop subtab** (~400 lines beta.html): Claude.
- **P3 public shop + tracking** (churpay-web React): Codex — brief cut from this spec.
- **P4 app card + pickup QR + merch-desk scan mode**: after P1–P3 prove out.
QA gates per phase mirror the mockups; end-to-end test: buy → pay (Paystack test) → ready →
ship (fake Paxi code) → tracking page reflects each step → refund → books show sale in project
totals but not in 18A export.
