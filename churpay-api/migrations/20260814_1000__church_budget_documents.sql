create table if not exists church_budget_documents (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  period_month date not null,
  expected_income numeric(14,2) not null default 0,
  capital_budget numeric(14,2) not null default 0,
  reserve_contribution numeric(14,2) not null default 0,
  opening_balance numeric(14,2) not null default 0,
  minimum_reserve numeric(14,2) not null default 0,
  registration_number text,
  assumptions text,
  resolution_reference text,
  approval_meeting_date date,
  status text not null default 'DRAFT',
  prepared_by uuid references members(id) on delete set null,
  approved_by uuid references members(id) on delete set null,
  approved_at timestamptz,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint church_budget_documents_month_start check (period_month = date_trunc('month', period_month)::date),
  constraint church_budget_documents_expected_income_nonnegative check (expected_income >= 0),
  constraint church_budget_documents_capital_nonnegative check (capital_budget >= 0),
  constraint church_budget_documents_reserve_contribution_nonnegative check (reserve_contribution >= 0),
  constraint church_budget_documents_minimum_reserve_nonnegative check (minimum_reserve >= 0),
  constraint church_budget_documents_status_check check (status in ('DRAFT', 'APPROVED'))
);

create unique index if not exists idx_church_budget_documents_unique_month
  on church_budget_documents (church_id, period_month);

create index if not exists idx_church_budget_documents_church_status
  on church_budget_documents (church_id, period_month desc, status);
