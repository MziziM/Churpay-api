create table if not exists church_expense_budgets (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  period_month date not null,
  category text not null,
  budget_amount numeric(14,2) not null,
  notes text,
  created_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint church_expense_budgets_amount_non_negative check (budget_amount >= 0),
  constraint church_expense_budgets_month_start check (period_month = date_trunc('month', period_month)::date)
);

create unique index if not exists idx_church_expense_budgets_unique_category_month
  on church_expense_budgets (church_id, period_month, lower(category));

create index if not exists idx_church_expense_budgets_church_month
  on church_expense_budgets (church_id, period_month desc, category);
