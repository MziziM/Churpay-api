-- Churpay's own payroll (founder 2026-10-07: "paying my team, I can't use Sage Payroll, I need my team in my portal").
-- The owner portal's Admin › Team pay. PAYE and UIF use the church payroll's calculator; reps get their CRM commission
-- and target bonus for the month before added to their payslip. SARS deductions stay off until Churpay registers.
create table if not exists team_pay_settings (
  id smallint primary key default 1 check (id = 1),
  employer_name text not null default 'Churpay (Pty) Ltd',
  employer_address text,
  paye_reference text,
  uif_reference text,
  sdl_reference text,
  sars_registered boolean not null default false,
  sdl_enabled boolean not null default false,
  pay_day smallint not null default 25 check (pay_day between 1 and 31),
  updated_by text,
  updated_at timestamptz not null default now()
);
insert into team_pay_settings (id) values (1) on conflict (id) do nothing;

create table if not exists team_pay_employees (
  id uuid primary key default gen_random_uuid(),
  full_name text not null,
  email text,
  phone text,
  role_title text,
  rep_email text,                       -- a sales rep: their CRM commission and bonus are added to the payslip
  base_salary_cents bigint not null default 0 check (base_salary_cents >= 0),
  id_number text,
  date_of_birth date,
  tax_number text,
  medical_dependants smallint not null default 0 check (medical_dependants >= 0),
  bank_name text,
  bank_account_holder text,
  bank_account_number text,
  bank_branch_code text,
  bank_account_type text,
  start_date date,
  end_date date,
  status text not null default 'ACTIVE' check (status in ('ACTIVE', 'LEFT')),
  created_by text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);
create unique index if not exists uq_team_pay_employees_rep on team_pay_employees (lower(rep_email)) where rep_email is not null;

create table if not exists team_pay_runs (
  id uuid primary key default gen_random_uuid(),
  month date not null unique,             -- the month paid for (first day)
  commission_month date not null,         -- CRM commission paid in this run: the month before
  pay_date date not null,
  status text not null default 'DRAFT' check (status in ('DRAFT', 'APPROVED', 'PAID')),
  sars_applied boolean not null default false,
  sdl_applied boolean not null default false,
  approved_by text,
  approved_at timestamptz,
  paid_by text,
  paid_at timestamptz,
  created_by text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

create table if not exists team_pay_items (
  id uuid primary key default gen_random_uuid(),
  run_id uuid not null references team_pay_runs(id) on delete cascade,
  employee_id uuid references team_pay_employees(id) on delete set null,
  employee_name text not null,
  role_title text,
  rep_email text,
  salary_cents bigint not null default 0,
  commission_cents bigint not null default 0,
  commission_churches integer not null default 0,
  bonus_cents bigint not null default 0,
  kit_cents bigint not null default 0,
  other_earnings_cents bigint not null default 0,
  other_deductions_cents bigint not null default 0,
  gross_cents bigint not null default 0,
  paye_cents bigint not null default 0,
  uif_employee_cents bigint not null default 0,
  uif_employer_cents bigint not null default 0,
  sdl_cents bigint not null default 0,
  net_cents bigint not null default 0,
  commission_note text,                   -- e.g. why commission is not in this run
  note text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  unique (run_id, employee_id)
);
create index if not exists idx_team_pay_items_run on team_pay_items (run_id, employee_name);
