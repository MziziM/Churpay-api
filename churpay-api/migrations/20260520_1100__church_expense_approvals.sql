alter table if exists church_expenses
  add column if not exists approved_at timestamptz,
  add column if not exists approved_by uuid references members(id) on delete set null,
  add column if not exists rejected_at timestamptz,
  add column if not exists rejected_by uuid references members(id) on delete set null,
  add column if not exists rejection_reason text;

alter table if exists church_expenses
  drop constraint if exists church_expenses_status_check;

update church_expenses
set
  status = 'APPROVED',
  approved_at = coalesce(approved_at, updated_at, created_at),
  approved_by = coalesce(approved_by, updated_by, created_by)
where coalesce(status, 'ACTIVE') = 'ACTIVE';

alter table if exists church_expenses
  alter column status set default 'PENDING';

alter table if exists church_expenses
  add constraint church_expenses_status_check
  check (status in ('ACTIVE', 'PENDING', 'APPROVED', 'REJECTED', 'VOIDED'));

create index if not exists idx_church_expenses_church_status_date
  on church_expenses (church_id, status, expense_date desc, created_at desc);
