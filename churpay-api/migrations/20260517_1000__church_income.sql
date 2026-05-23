create table if not exists church_income (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  amount numeric(14,2) not null,
  category text,
  payer text,
  description text,
  reference text,
  source text not null default 'MANUAL',
  income_date date not null default current_date,
  notes text,
  created_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint church_income_amount_positive check (amount > 0)
);

create index if not exists idx_church_income_church_date
  on church_income (church_id, income_date desc, created_at desc);

create index if not exists idx_church_income_church_source
  on church_income (church_id, source, income_date desc);

alter table if exists statement_import_rows
  add column if not exists income_category text,
  add column if not exists posted_income_id uuid references church_income(id) on delete set null;
