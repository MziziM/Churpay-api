-- Remaining gaps, batches C and D (founder 2026-11-10 "build them"): invoices the church sends (hall hire, school
-- fees, conference groups) with what is owed to it by due date, and the VAT summary for a VAT-registered church.
-- src/sales-invoices.js, src/routes.finance-close.js, public/admin/beta-invoices.js.

create table if not exists church_customers (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  name text not null,
  email text,
  phone text,
  address text,
  vat_number text,
  active boolean not null default true,
  created_at timestamptz not null default now()
);
create index if not exists idx_church_customers_church on church_customers (church_id, lower(name));

create table if not exists church_sales_invoices (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  number text not null,
  customer_id uuid not null references church_customers(id) on delete restrict,
  issue_date date not null,
  due_date date not null,
  category text not null,
  fund_id uuid references funds(id) on delete set null,
  notes text,
  subtotal numeric(14,2) not null check (subtotal >= 0),
  vat numeric(14,2) not null default 0 check (vat >= 0),
  total numeric(14,2) not null check (total > 0),
  status text not null default 'ISSUED' check (status in ('ISSUED', 'VOIDED')),
  void_reason text,
  sent_to text,
  sent_at timestamptz,
  created_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  constraint church_sales_invoices_due check (due_date >= issue_date)
);
create unique index if not exists uq_church_sales_invoices_number on church_sales_invoices (church_id, number);
create index if not exists idx_church_sales_invoices_due on church_sales_invoices (church_id, due_date);

create table if not exists church_sales_invoice_lines (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  invoice_id uuid not null references church_sales_invoices(id) on delete cascade,
  description text not null,
  quantity numeric(12,2) not null default 1 check (quantity > 0),
  unit_price numeric(14,2) not null check (unit_price >= 0),
  vat_rate numeric(5,2) not null default 0 check (vat_rate in (0, 15)),
  line_total numeric(14,2) not null,
  line_vat numeric(14,2) not null default 0
);
create index if not exists idx_church_sales_invoice_lines on church_sales_invoice_lines (invoice_id);

-- money received against an invoice is other income, so the bank inbox matches it like any other
create table if not exists church_sales_invoice_payments (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  invoice_id uuid not null references church_sales_invoices(id) on delete cascade,
  paid_on date not null,
  amount numeric(14,2) not null check (amount > 0),
  reference text,
  income_id uuid references church_income(id) on delete set null,
  created_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now()
);
create index if not exists idx_church_sales_invoice_payments on church_sales_invoice_payments (invoice_id);

-- closed books cover invoices too
drop trigger if exists trg_church_sales_invoices_period_lock on church_sales_invoices;
create trigger trg_church_sales_invoices_period_lock
  before insert or update or delete on church_sales_invoices
  for each row execute function church_finance_lock_guard('issue_date', '{total,vat,subtotal,status,customer_id}');

-- a VAT-registered church: its VAT number and how often it files (1, 2, 4, 6 or 12 months; most churches 2)
create table if not exists church_vat_settings (
  church_id uuid primary key references churches(id) on delete cascade,
  registered boolean not null default false,
  vat_number text,
  period_months integer not null default 2 check (period_months in (1, 2, 4, 6, 12)),
  first_period_month integer not null default 1 check (first_period_month between 1 and 12),
  updated_by uuid references members(id) on delete set null,
  updated_at timestamptz not null default now()
);
