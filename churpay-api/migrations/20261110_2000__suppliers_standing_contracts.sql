-- Purchase gaps, step 4 (founder 2026-11-10): suppliers fill in their own details from a link, supplier documents with
-- expiry dates, standing orders for regular services, and the church's contracts register with renewal reminders.
-- src/routes.purchase.js, src/purchase-reminders.js, public/supplier.html, public/admin/beta-purchase.js.

alter table church_suppliers add column if not exists vat_number text;
alter table church_suppliers add column if not exists address text;
alter table church_suppliers add column if not exists details_from_supplier_at timestamptz;

-- the link a supplier opens to fill in their own details (no account); a bank account they give still needs a church
-- person to confirm it from the bank letter
create table if not exists church_supplier_detail_links (
  token text primary key,
  church_id uuid not null references churches(id) on delete cascade,
  supplier_id uuid not null references church_suppliers(id) on delete cascade,
  created_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  expires_at timestamptz not null,
  used_at timestamptz,
  used_count integer not null default 0
);
create index if not exists idx_church_supplier_detail_links_supplier on church_supplier_detail_links (supplier_id, created_at desc);

create table if not exists church_supplier_documents (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  supplier_id uuid not null references church_suppliers(id) on delete cascade,
  kind text not null check (kind in ('BANK_LETTER', 'TAX_CLEARANCE', 'BEE', 'CIPC', 'OTHER')),
  filename text not null,
  mime_type text not null,
  document bytea not null,
  expires_on date,
  from_supplier boolean not null default false,
  uploaded_by uuid references members(id) on delete set null,
  reminded_at timestamptz,
  created_at timestamptz not null default now()
);
create index if not exists idx_church_supplier_documents_supplier on church_supplier_documents (supplier_id, created_at desc);
create index if not exists idx_church_supplier_documents_expiry on church_supplier_documents (church_id, expires_on) where expires_on is not null;

-- standing orders: approved once for the whole term, then each month's order is raised inside the monthly limit
create table if not exists church_purchase_standing_orders (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  ref text not null,
  supplier_id uuid not null references church_suppliers(id) on delete restrict,
  title text not null,
  details text,
  category text,
  ministry_id uuid,
  monthly_limit numeric(14,2) not null check (monthly_limit > 0),
  starts_on date not null,
  ends_on date not null,
  total_limit numeric(14,2) not null check (total_limit > 0),
  status text not null default 'AWAITING_APPROVAL' check (status in ('AWAITING_APPROVAL', 'ACTIVE', 'REJECTED', 'ENDED', 'CANCELLED')),
  requested_by uuid references members(id) on delete set null,
  approved_at timestamptz,
  rejected_reason text,
  council_minute text,
  ended_at timestamptz,
  end_reason text,
  contract_id uuid,
  created_at timestamptz not null default now(),
  constraint church_purchase_standing_orders_dates check (ends_on >= starts_on)
);
create unique index if not exists uq_church_purchase_standing_orders_ref on church_purchase_standing_orders (church_id, ref);

create table if not exists church_purchase_standing_approvals (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  standing_id uuid not null references church_purchase_standing_orders(id) on delete cascade,
  step text not null,
  decision text not null check (decision in ('APPROVED', 'REJECTED')),
  member_pk uuid references members(id) on delete set null,
  not_related boolean not null default false,
  note text,
  created_at timestamptz not null default now()
);
create index if not exists idx_church_purchase_standing_approvals on church_purchase_standing_approvals (standing_id, created_at);

-- a month's order raised from a standing order is an ordinary purchase, already approved
alter table church_purchase_requests add column if not exists standing_order_id uuid references church_purchase_standing_orders(id) on delete set null;
create index if not exists idx_church_purchase_requests_standing on church_purchase_requests (standing_order_id) where standing_order_id is not null;

-- standing orders get their own numbers (SO-2026-0001)
alter table church_purchase_counters drop constraint if exists church_purchase_counters_kind_check;
alter table church_purchase_counters add constraint church_purchase_counters_kind_check check (kind in ('REQUEST', 'ORDER', 'STANDING'));

-- the contracts register: leases, insurance, service agreements, with the day to act before they renew or end
create table if not exists church_contracts (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  supplier_id uuid references church_suppliers(id) on delete set null,
  title text not null,
  counterparty text,
  kind text not null default 'SERVICE' check (kind in ('LEASE', 'INSURANCE', 'SERVICE', 'SUPPLY', 'OTHER')),
  starts_on date,
  ends_on date,
  notice_days integer not null default 30 check (notice_days >= 0 and notice_days <= 365),
  auto_renews boolean not null default false,
  amount numeric(14,2) check (amount is null or amount >= 0),
  amount_period text not null default 'MONTH' check (amount_period in ('MONTH', 'YEAR', 'ONCE')),
  notes text,
  filename text,
  mime_type text,
  document bytea,
  status text not null default 'ACTIVE' check (status in ('ACTIVE', 'ENDED')),
  ended_at timestamptz,
  reminded_for date,
  created_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);
create index if not exists idx_church_contracts_church_end on church_contracts (church_id, ends_on);
alter table church_purchase_standing_orders drop constraint if exists church_purchase_standing_orders_contract_fk;
alter table church_purchase_standing_orders add constraint church_purchase_standing_orders_contract_fk foreign key (contract_id) references church_contracts(id) on delete set null;
