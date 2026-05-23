create table if not exists church_expenses (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  amount numeric(14,2) not null,
  category text,
  payee text,
  description text,
  reference text,
  source text not null default 'MANUAL',
  expense_date date not null default current_date,
  notes text,
  created_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint church_expenses_amount_positive check (amount > 0)
);

create index if not exists idx_church_expenses_church_date
  on church_expenses (church_id, expense_date desc, created_at desc);

create index if not exists idx_church_expenses_church_source
  on church_expenses (church_id, source, expense_date desc);
