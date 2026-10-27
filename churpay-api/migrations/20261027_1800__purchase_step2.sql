-- Purchase, step 2 (founder 2026-10-27: "step two"): receive, match the invoice, pay.
-- The order moves SENT -> RECEIVED -> INVOICED -> PAID. Paying records an approved expense (source PURCHASE) with the
-- invoice as its receipt, emails the supplier the proof of payment, and is matched to its bank statement line.

alter table church_purchase_requests drop constraint if exists church_purchase_requests_status_check;
alter table church_purchase_requests add constraint church_purchase_requests_status_check
  check (status in ('QUOTING', 'AWAITING_APPROVAL', 'APPROVED', 'ORDERED', 'PAID', 'REJECTED', 'CANCELLED'));

alter table church_purchase_orders drop constraint if exists church_purchase_orders_status_check;
alter table church_purchase_orders add constraint church_purchase_orders_status_check
  check (status in ('SENT', 'RECEIVED', 'INVOICED', 'PAID', 'CANCELLED'));

alter table church_purchase_orders
  -- received: who confirmed, all or part, the delivery note
  add column if not exists received_at timestamptz,
  add column if not exists received_by uuid references members(id) on delete set null,
  add column if not exists received_all boolean,
  add column if not exists received_note text,
  add column if not exists delivery_filename text,
  add column if not exists delivery_mime text,
  add column if not exists delivery_doc bytea,
  add column if not exists asset_id uuid references church_assets(id) on delete set null,
  -- the supplier's invoice, checked against the order
  add column if not exists invoice_number text,
  add column if not exists invoice_date date,
  add column if not exists invoice_amount numeric(14,2) check (invoice_amount is null or invoice_amount > 0),
  add column if not exists invoice_vat numeric(14,2) not null default 0 check (invoice_vat >= 0),
  add column if not exists invoice_filename text,
  add column if not exists invoice_mime text,
  add column if not exists invoice_doc bytea,
  add column if not exists invoice_by uuid references members(id) on delete set null,
  add column if not exists invoice_at timestamptz,
  add column if not exists invoice_differs boolean not null default false,
  add column if not exists difference_accepted_by uuid references members(id) on delete set null,
  add column if not exists difference_reason text,
  -- paid
  add column if not exists paid_at timestamptz,
  add column if not exists paid_on date,
  add column if not exists paid_by uuid references members(id) on delete set null,
  add column if not exists paid_reference text,
  add column if not exists pop_filename text,
  add column if not exists pop_mime text,
  add column if not exists pop_doc bytea,
  add column if not exists paid_to jsonb,
  add column if not exists expense_id uuid references church_expenses(id) on delete set null,
  add column if not exists bank_line_id uuid references statement_inbox_rows(id) on delete set null,
  add column if not exists bank_matched_at timestamptz;

-- the same supplier invoice is never entered twice
create unique index if not exists uq_church_purchase_orders_invoice
  on church_purchase_orders (church_id, supplier_id, lower(invoice_number))
  where invoice_number is not null and status <> 'CANCELLED';
create index if not exists idx_church_purchase_orders_status on church_purchase_orders (church_id, status);
