alter table church_payroll_employees
  add column if not exists id_number text,
  add column if not exists date_of_birth date,
  add column if not exists uif_number text,
  add column if not exists bank_account_holder text,
  add column if not exists bank_account_number text,
  add column if not exists bank_branch_code text,
  add column if not exists bank_account_type text,
  add column if not exists paye_exempt boolean not null default false,
  add column if not exists uif_exempt boolean not null default false,
  add column if not exists sdl_exempt boolean not null default false,
  add column if not exists medical_dependants integer not null default 0,
  add column if not exists retirement_employee numeric(14,2) not null default 0;

alter table church_payroll_runs
  add column if not exists tax_year integer,
  add column if not exists paye_total numeric(14,2) not null default 0,
  add column if not exists employee_uif_total numeric(14,2) not null default 0,
  add column if not exists employer_uif_total numeric(14,2) not null default 0,
  add column if not exists sdl_total numeric(14,2) not null default 0,
  add column if not exists employer_cost_total numeric(14,2) not null default 0,
  add column if not exists statutory_profile jsonb not null default '{}'::jsonb;

alter table church_payroll_items
  add column if not exists taxable_pay numeric(14,2) not null default 0,
  add column if not exists paye numeric(14,2) not null default 0,
  add column if not exists employee_uif numeric(14,2) not null default 0,
  add column if not exists employer_uif numeric(14,2) not null default 0,
  add column if not exists sdl numeric(14,2) not null default 0,
  add column if not exists employer_cost numeric(14,2) not null default 0,
  add column if not exists annualized_taxable_pay numeric(14,2) not null default 0,
  add column if not exists annualized_tax numeric(14,2) not null default 0,
  add column if not exists income_source_code text not null default '3601',
  add column if not exists paye_source_code text not null default '4102',
  add column if not exists uif_source_code text not null default '4141',
  add column if not exists statutory_notes text;

create table if not exists church_payroll_emp201_returns (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  period_month date not null,
  tax_year integer not null,
  paye_total numeric(14,2) not null default 0,
  employee_uif_total numeric(14,2) not null default 0,
  employer_uif_total numeric(14,2) not null default 0,
  sdl_total numeric(14,2) not null default 0,
  eti_total numeric(14,2) not null default 0,
  total_due numeric(14,2) not null default 0,
  prn text,
  status text not null default 'DRAFT',
  due_date date,
  notes text,
  created_by uuid references members(id) on delete set null,
  updated_by uuid references members(id) on delete set null,
  filed_by uuid references members(id) on delete set null,
  filed_at timestamptz,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint church_payroll_emp201_status_check check (status in ('DRAFT', 'FILED', 'PAID', 'VOIDED')),
  constraint church_payroll_emp201_month_unique unique (church_id, period_month)
);

create index if not exists idx_church_payroll_emp201_church_month
  on church_payroll_emp201_returns (church_id, period_month desc);

create table if not exists church_payroll_tax_certificates (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  employee_id uuid references church_payroll_employees(id) on delete set null,
  tax_year integer not null,
  certificate_type text not null default 'IRP5',
  certificate_number text not null,
  employee_name text not null,
  gross_income numeric(14,2) not null default 0,
  taxable_income numeric(14,2) not null default 0,
  paye_total numeric(14,2) not null default 0,
  employee_uif_total numeric(14,2) not null default 0,
  employer_uif_total numeric(14,2) not null default 0,
  sdl_total numeric(14,2) not null default 0,
  data jsonb not null default '{}'::jsonb,
  status text not null default 'DRAFT',
  issued_by uuid references members(id) on delete set null,
  issued_at timestamptz,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint church_payroll_tax_certificate_status_check check (status in ('DRAFT', 'ISSUED', 'VOIDED')),
  constraint church_payroll_tax_certificate_unique unique (church_id, employee_id, tax_year)
);

create index if not exists idx_church_payroll_tax_certificates_church_year
  on church_payroll_tax_certificates (church_id, tax_year, employee_name);
