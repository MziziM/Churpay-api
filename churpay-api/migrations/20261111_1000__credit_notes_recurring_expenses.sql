-- Remaining gaps, batch B (founder 2026-11-10 "build them"): supplier credit notes on Purchase invoices, and recurring
-- expenses that create themselves (as pending, for approval) each month, quarter or year.

-- credits on an invoice not yet paid lower what is owed; on a paid one the refund is recorded as other income
alter table church_purchase_orders add column if not exists credit_total numeric(14,2) not null default 0 check (credit_total >= 0);

create table if not exists church_purchase_credit_notes (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  request_id uuid not null references church_purchase_requests(id) on delete cascade,
  order_id uuid not null references church_purchase_orders(id) on delete cascade,
  number text not null,
  credit_date date not null,
  amount numeric(14,2) not null check (amount > 0),
  reason text not null,
  after_payment boolean not null default false,
  income_id uuid references church_income(id) on delete set null,
  filename text,
  mime_type text,
  document bytea,
  created_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now()
);
create unique index if not exists uq_church_purchase_credit_notes_number on church_purchase_credit_notes (order_id, lower(number));

create table if not exists church_recurring_expenses (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  payee text not null,
  category text not null,
  amount numeric(14,2) not null check (amount > 0),
  vat_amount numeric(14,2) not null default 0 check (vat_amount >= 0),
  description text,
  fund_id uuid references funds(id) on delete set null,
  campus_id uuid references church_campuses(id) on delete set null,
  frequency text not null default 'MONTHLY' check (frequency in ('MONTHLY', 'QUARTERLY', 'YEARLY')),
  day_of_month integer not null default 1 check (day_of_month between 1 and 28),
  next_date date not null,
  ends_on date,
  active boolean not null default true,
  last_created_on date,
  last_error text,
  created_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);
create index if not exists idx_church_recurring_expenses_due on church_recurring_expenses (next_date) where active;
alter table church_expenses add column if not exists recurring_id uuid references church_recurring_expenses(id) on delete set null;
