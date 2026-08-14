alter table if exists church_expense_budgets
  add column if not exists status text not null default 'APPROVED',
  add column if not exists source text not null default 'MANUAL',
  add column if not exists approved_by uuid references members(id) on delete set null,
  add column if not exists approved_at timestamptz;

update church_expense_budgets
set approved_at = coalesce(approved_at, updated_at, created_at)
where status = 'APPROVED';

alter table if exists church_expense_budgets
  drop constraint if exists church_expense_budgets_status_check;

alter table if exists church_expense_budgets
  add constraint church_expense_budgets_status_check
  check (status in ('DRAFT', 'APPROVED'));

alter table if exists church_expense_budgets
  drop constraint if exists church_expense_budgets_source_check;

alter table if exists church_expense_budgets
  add constraint church_expense_budgets_source_check
  check (source in ('MANUAL', 'AUTO_ROLLOVER', 'AUTO_AVERAGE'));

create index if not exists idx_church_expense_budgets_church_month_status
  on church_expense_budgets (church_id, period_month desc, status);
