alter table if exists church_expenses
  add column if not exists status text not null default 'ACTIVE',
  add column if not exists updated_by uuid references members(id) on delete set null,
  add column if not exists voided_at timestamptz,
  add column if not exists voided_by uuid references members(id) on delete set null,
  add column if not exists void_reason text;

do $$
begin
  if not exists (
    select 1
    from pg_constraint
    where conname = 'church_expenses_status_check'
  ) then
    alter table church_expenses
      add constraint church_expenses_status_check
      check (status in ('ACTIVE', 'VOIDED'));
  end if;
end $$;

create index if not exists idx_church_expenses_church_status_date
  on church_expenses (church_id, status, expense_date desc, created_at desc);

create table if not exists church_expense_audit_logs (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  expense_id uuid references church_expenses(id) on delete set null,
  action text not null,
  actor_id uuid references members(id) on delete set null,
  before_data jsonb,
  after_data jsonb,
  reason text,
  created_at timestamptz not null default now()
);

create index if not exists idx_church_expense_audit_logs_church_created
  on church_expense_audit_logs (church_id, created_at desc);

create index if not exists idx_church_expense_audit_logs_expense
  on church_expense_audit_logs (expense_id, created_at desc);
