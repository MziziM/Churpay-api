create table if not exists church_pledges (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  fund_id uuid references funds(id) on delete set null,
  member_id uuid references members(id) on delete set null,
  donor_name text,
  donor_email text,
  donor_phone text,
  pledged_amount numeric(12,2) not null,
  start_date date not null default current_date,
  target_date date,
  status text not null default 'ACTIVE',
  notes text,
  created_by uuid references members(id) on delete set null,
  updated_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint church_pledges_amount_positive check (pledged_amount > 0),
  constraint church_pledges_status_check check (upper(status) in ('ACTIVE','FULFILLED','CANCELLED'))
);

create index if not exists idx_church_pledges_church_status_date
  on church_pledges (church_id, status, target_date, created_at desc);

create index if not exists idx_church_pledges_church_fund
  on church_pledges (church_id, fund_id);
