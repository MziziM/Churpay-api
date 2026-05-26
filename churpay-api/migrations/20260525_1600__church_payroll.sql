create table if not exists church_payroll_employees (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  member_id uuid references members(id) on delete set null,
  employee_number text,
  full_name text not null,
  email text,
  phone text,
  role_title text,
  pay_type text not null default 'MONTHLY',
  base_salary numeric(14,2) not null default 0,
  bank_name text,
  bank_account_last4 text,
  tax_number text,
  status text not null default 'ACTIVE',
  start_date date,
  end_date date,
  notes text,
  created_by uuid references members(id) on delete set null,
  updated_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint church_payroll_employees_pay_type_check check (pay_type in ('MONTHLY', 'HOURLY', 'STIPEND')),
  constraint church_payroll_employees_status_check check (status in ('ACTIVE', 'INACTIVE')),
  constraint church_payroll_employees_base_salary_nonnegative check (base_salary >= 0)
);

create index if not exists idx_church_payroll_employees_church_status
  on church_payroll_employees (church_id, status, full_name);

create table if not exists church_payroll_runs (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  title text,
  period_start date not null,
  period_end date not null,
  pay_date date not null,
  status text not null default 'DRAFT',
  gross_total numeric(14,2) not null default 0,
  deduction_total numeric(14,2) not null default 0,
  net_total numeric(14,2) not null default 0,
  expense_id uuid references church_expenses(id) on delete set null,
  notes text,
  approved_by uuid references members(id) on delete set null,
  approved_at timestamptz,
  paid_by uuid references members(id) on delete set null,
  paid_at timestamptz,
  voided_by uuid references members(id) on delete set null,
  voided_at timestamptz,
  void_reason text,
  created_by uuid references members(id) on delete set null,
  updated_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint church_payroll_runs_period_check check (period_end >= period_start),
  constraint church_payroll_runs_status_check check (status in ('DRAFT', 'APPROVED', 'PAID', 'VOIDED')),
  constraint church_payroll_runs_totals_nonnegative check (gross_total >= 0 and deduction_total >= 0 and net_total >= 0)
);

create index if not exists idx_church_payroll_runs_church_period
  on church_payroll_runs (church_id, period_end desc, created_at desc);

create table if not exists church_payroll_items (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  run_id uuid not null references church_payroll_runs(id) on delete cascade,
  employee_id uuid references church_payroll_employees(id) on delete set null,
  employee_name text not null,
  role_title text,
  gross_pay numeric(14,2) not null default 0,
  deductions numeric(14,2) not null default 0,
  net_pay numeric(14,2) not null default 0,
  benefits numeric(14,2) not null default 0,
  notes text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint church_payroll_items_amounts_nonnegative check (gross_pay >= 0 and deductions >= 0 and net_pay >= 0 and benefits >= 0)
);

create index if not exists idx_church_payroll_items_run
  on church_payroll_items (run_id, employee_name);

create table if not exists church_payroll_audit_logs (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  run_id uuid references church_payroll_runs(id) on delete set null,
  employee_id uuid references church_payroll_employees(id) on delete set null,
  action text not null,
  actor_id uuid references members(id) on delete set null,
  before_data jsonb,
  after_data jsonb,
  reason text,
  created_at timestamptz not null default now()
);

create index if not exists idx_church_payroll_audit_logs_church_created
  on church_payroll_audit_logs (church_id, created_at desc);
