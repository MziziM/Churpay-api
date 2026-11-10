-- Finance/Purchase gaps, step 3 (founder 2026-11-10): change an order after it was sent, with a fresh approval, and
-- one list of what the church owes its suppliers by due date (src/routes.purchase.js, src/purchase-rules.js).

alter table church_purchase_orders add column if not exists revision integer not null default 0;
alter table church_purchase_orders add column if not exists invoice_due_date date;
alter table church_suppliers add column if not exists payment_terms_days integer
  check (payment_terms_days is null or (payment_terms_days >= 0 and payment_terms_days <= 180));

create table if not exists church_purchase_order_changes (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  request_id uuid not null references church_purchase_requests(id) on delete cascade,
  order_id uuid not null references church_purchase_orders(id) on delete cascade,
  revision integer not null,
  old_amount numeric(14,2) not null,
  new_amount numeric(14,2) not null check (new_amount > 0),
  what text not null,
  reason text not null,
  status text not null default 'PENDING' check (status in ('PENDING', 'APPROVED', 'REJECTED', 'CANCELLED')),
  requested_by uuid references members(id) on delete set null,
  rejected_reason text,
  council_minute text,
  decided_at timestamptz,
  sent_to text,
  sent_at timestamptz,
  created_at timestamptz not null default now()
);
create index if not exists idx_church_purchase_order_changes_order on church_purchase_order_changes (order_id, created_at desc);
-- one change waits at a time for an order
create unique index if not exists uq_church_purchase_order_changes_pending on church_purchase_order_changes (order_id) where status = 'PENDING';

create table if not exists church_purchase_change_approvals (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  change_id uuid not null references church_purchase_order_changes(id) on delete cascade,
  step text not null,
  decision text not null check (decision in ('APPROVED', 'REJECTED')),
  member_pk uuid references members(id) on delete set null,
  not_related boolean not null default false,
  note text,
  created_at timestamptz not null default now()
);
create index if not exists idx_church_purchase_change_approvals_change on church_purchase_change_approvals (change_id, created_at);
