-- Purchase, step 3 (founder 2026-10-27: "step three"): a link a supplier opens without an account (api.churpay.com/o/s/<token>)
-- to send a quote for an ask, or the invoice for an order. One link per supplier, ask and kind; it works until the ask
-- leaves quoting (a quote) or the order is paid (an invoice).
create table if not exists church_purchase_links (
  token text primary key,
  church_id uuid not null references churches(id) on delete cascade,
  request_id uuid not null references church_purchase_requests(id) on delete cascade,
  supplier_id uuid not null references church_suppliers(id) on delete cascade,
  kind text not null check (kind in ('QUOTE', 'INVOICE')),
  created_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  expires_at timestamptz not null default (now() + interval '60 days'),
  used_at timestamptz,
  used_count int not null default 0
);
create unique index if not exists uq_church_purchase_links_one on church_purchase_links (request_id, supplier_id, kind);

-- a quote or an invoice the supplier sent through the link has no Churpay member behind it
alter table church_purchase_quotes add column if not exists from_supplier boolean not null default false;
alter table church_purchase_orders add column if not exists invoice_from_supplier boolean not null default false;
