-- The year's budget (founder 2026-11-18: "how budget should work for organizations, is our budget budgeting?" then
-- "build all"). Until now a church planned one month's spending by category. A year's budget has twelve months,
-- money in as well as money out, a line can belong to one ministry or branch, the board approves it once, later
-- changes are kept as revisions, and it can be read year to date with a forecast. src/budget-year.js.

create table if not exists church_budget_settings (
  church_id uuid primary key references churches(id) on delete cascade,
  fy_start_month int not null default 1 check (fy_start_month between 1 and 12),
  updated_by uuid references members(id) on delete set null,
  updated_at timestamptz not null default now()
);

create table if not exists church_budget_lines (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  fy_start date not null check (fy_start = date_trunc('month', fy_start)::date),
  kind text not null check (kind in ('INCOME', 'EXPENSE')),
  -- money out: the expense category. Money in: the fund's name when fund_id is set, else the other-income category.
  category text not null,
  fund_id uuid references funds(id) on delete set null,
  ministry_id uuid references church_ministries(id) on delete set null,
  campus_id uuid,
  months numeric(14,2)[] not null check (array_length(months, 1) = 12),
  -- what the board approved; set once, at approval. months may be revised afterwards.
  original_months numeric(14,2)[],
  status text not null default 'DRAFT' check (status in ('DRAFT', 'APPROVED')),
  notes text,
  created_by uuid references members(id) on delete set null,
  updated_by uuid references members(id) on delete set null,
  approved_by uuid references members(id) on delete set null,
  approved_at timestamptz,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);
create unique index if not exists church_budget_lines_one_per_place
  on church_budget_lines (church_id, fy_start, kind, lower(category),
    coalesce(fund_id, '00000000-0000-0000-0000-000000000000'::uuid),
    coalesce(ministry_id, '00000000-0000-0000-0000-000000000000'::uuid),
    coalesce(campus_id, '00000000-0000-0000-0000-000000000000'::uuid));
create index if not exists church_budget_lines_church_year on church_budget_lines (church_id, fy_start);

create table if not exists church_budget_revisions (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  line_id uuid references church_budget_lines(id) on delete set null,
  fy_start date not null,
  kind text not null,
  label text not null,
  old_months numeric(14,2)[],
  new_months numeric(14,2)[],
  reason text not null,
  changed_by uuid references members(id) on delete set null,
  changed_at timestamptz not null default now()
);
create index if not exists church_budget_revisions_church_year on church_budget_revisions (church_id, fy_start, changed_at desc);

-- which ministry an expense belongs to, so a ministry's spending can be read against its budget
alter table church_expenses add column if not exists ministry_id uuid references church_ministries(id) on delete set null;
create index if not exists idx_church_expenses_ministry on church_expenses (church_id, ministry_id) where ministry_id is not null;

-- a month's category line may now come from the year's budget
alter table if exists church_expense_budgets drop constraint if exists church_expense_budgets_source_check;
alter table if exists church_expense_budgets
  add constraint church_expense_budgets_source_check
  check (source in ('MANUAL', 'AUTO_ROLLOVER', 'AUTO_AVERAGE', 'YEAR_BUDGET'));
