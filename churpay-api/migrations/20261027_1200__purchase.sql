-- Purchase (e-procurement), step 1 (founder 2026-10-27: "if we were to add e procurement on church", then the answers:
-- name "Purchase", quotes from R2 000, included on Church+ and a R199/month add-on for Growth, ministry leaders ask).
-- Ask -> quotes -> approve by amount -> order sent to the supplier. Receiving, invoice match and paying come in step 2.

-- Add-ons a church has on top of its plan. The owner switches one on from the owner portal.
create table if not exists church_addons (
  church_id uuid not null references churches(id) on delete cascade,
  code text not null check (code in ('PURCHASE')),
  status text not null default 'ACTIVE' check (status in ('REQUESTED', 'ACTIVE', 'ENDED')),
  billing text not null default 'MONTHLY' check (billing in ('MONTHLY', 'ANNUAL')),
  requested_at timestamptz,
  requested_by uuid references members(id) on delete set null,
  started_at timestamptz,
  ended_at timestamptz,
  set_by text,
  note text,
  updated_at timestamptz not null default now(),
  primary key (church_id, code)
);

-- The amounts where the rules step up. Each church can change them.
create table if not exists church_purchase_settings (
  church_id uuid primary key references churches(id) on delete cascade,
  quote_from numeric(14,2) not null default 2000 check (quote_from >= 0),
  pastor_from numeric(14,2) not null default 10000 check (pastor_from >= 0),
  council_from numeric(14,2) not null default 20000 check (council_from >= 0),
  updated_by uuid references members(id) on delete set null,
  updated_at timestamptz not null default now()
);

create table if not exists church_suppliers (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  name text not null,
  cipc_number text,
  contact_name text,
  phone text,
  email text,
  category text,
  notes text,
  -- the bank account in use, confirmed by a second person from the supplier's bank letter
  bank_name text,
  bank_account_number text,
  bank_branch_code text,
  bank_account_holder text,
  bank_entered_by uuid references members(id) on delete set null,
  bank_confirmed_by uuid references members(id) on delete set null,
  bank_confirmed_at timestamptz,
  -- a new or changed account waits here until someone else confirms it
  pending_bank jsonb,
  pending_bank_by uuid references members(id) on delete set null,
  pending_bank_at timestamptz,
  active boolean not null default true,
  created_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);
create unique index if not exists uq_church_suppliers_name on church_suppliers (church_id, lower(name)) where active;
create index if not exists idx_church_suppliers_church on church_suppliers (church_id, active, name);

create table if not exists church_purchase_requests (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  ref text not null,
  title text not null,
  details text,
  reason text,
  ministry_id uuid references church_ministries(id) on delete set null,
  category text,
  estimate numeric(14,2) not null check (estimate > 0),
  needed_by date,
  emergency boolean not null default false,
  status text not null default 'QUOTING' check (status in ('QUOTING', 'AWAITING_APPROVAL', 'APPROVED', 'ORDERED', 'REJECTED', 'CANCELLED')),
  requested_by uuid references members(id) on delete set null,
  chosen_quote_id uuid,
  choose_reason text,
  one_quote_reason text,
  split_note text,
  council_minute text,
  council_date date,
  submitted_at timestamptz,
  approved_at timestamptz,
  rejected_reason text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);
create unique index if not exists uq_church_purchase_requests_ref on church_purchase_requests (church_id, ref);
create index if not exists idx_church_purchase_requests_church on church_purchase_requests (church_id, status, created_at desc);

create table if not exists church_purchase_quotes (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  request_id uuid not null references church_purchase_requests(id) on delete cascade,
  supplier_id uuid not null references church_suppliers(id) on delete restrict,
  amount numeric(14,2) not null check (amount > 0),
  delivery_days int check (delivery_days is null or delivery_days between 0 and 365),
  note text,
  filename text,
  mime_type text,
  document bytea,
  added_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now()
);
create index if not exists idx_church_purchase_quotes_request on church_purchase_quotes (request_id, amount);

create table if not exists church_purchase_approvals (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  request_id uuid not null references church_purchase_requests(id) on delete cascade,
  step text not null check (step in ('TREASURER', 'PASTOR', 'COUNCIL')),
  decision text not null check (decision in ('APPROVED', 'REJECTED')),
  member_pk uuid references members(id) on delete set null,
  not_related boolean not null default false,
  note text,
  created_at timestamptz not null default now()
);
create unique index if not exists uq_church_purchase_approvals_step on church_purchase_approvals (request_id, step) where decision = 'APPROVED';

create table if not exists church_purchase_orders (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  request_id uuid not null unique references church_purchase_requests(id) on delete cascade,
  po_number text not null,
  supplier_id uuid not null references church_suppliers(id) on delete restrict,
  amount numeric(14,2) not null check (amount > 0),
  category text,
  status text not null default 'SENT' check (status in ('SENT', 'CANCELLED')),
  sent_to text,
  sent_at timestamptz,
  created_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now()
);
create unique index if not exists uq_church_purchase_orders_po on church_purchase_orders (church_id, po_number);

create table if not exists church_purchase_counters (
  church_id uuid not null references churches(id) on delete cascade,
  kind text not null check (kind in ('REQUEST', 'ORDER')),
  year int not null,
  last_value int not null default 0,
  primary key (church_id, kind, year)
);

-- every step, for the auditor and the AGM
create table if not exists church_purchase_events (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  request_id uuid references church_purchase_requests(id) on delete cascade,
  supplier_id uuid references church_suppliers(id) on delete cascade,
  action text not null,
  member_pk uuid references members(id) on delete set null,
  detail jsonb not null default '{}'::jsonb,
  created_at timestamptz not null default now()
);
create index if not exists idx_church_purchase_events_church on church_purchase_events (church_id, created_at desc);
