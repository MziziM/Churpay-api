-- Running offices (founder 2026-10-07: "build all"): which office each person, cost and item belongs to; expense claims
-- paid with the next pay run; leave; contracts and documents per person; an equipment register; company deadlines.
create table if not exists company_offices (
  id uuid primary key default gen_random_uuid(),
  name text not null,
  city text,
  province text,                      -- churches in this province count towards this office's income
  kind text not null default 'OFFICE' check (kind in ('HQ', 'OFFICE', 'COWORK')),
  opened_on date,
  closed_on date,
  created_at timestamptz not null default now()
);
insert into company_offices (name, city, province, kind)
select 'Head office', 'Johannesburg', 'Gauteng', 'HQ' where not exists (select 1 from company_offices);

alter table team_pay_employees add column if not exists office_id uuid references company_offices(id) on delete set null;
alter table team_pay_employees add column if not exists annual_leave_days numeric(5,1) not null default 15;
alter table finance_entries add column if not exists office_id uuid references company_offices(id) on delete set null;
alter table team_pay_items add column if not exists reimbursement_cents bigint not null default 0;

create table if not exists team_expense_claims (
  id uuid primary key default gen_random_uuid(),
  employee_id uuid references team_pay_employees(id) on delete set null,
  claimed_by text not null,           -- who sent it (a rep's own sign-in, or the owner on someone's behalf)
  category text not null default 'TRAVEL',
  description text not null,
  amount_cents bigint not null check (amount_cents > 0),
  spent_on date not null,
  receipt_data bytea,
  receipt_mime text,
  receipt_name text,
  status text not null default 'SUBMITTED' check (status in ('SUBMITTED', 'APPROVED', 'REJECTED', 'PAID')),
  decided_by text,
  decided_at timestamptz,
  reject_reason text,
  paid_run_id uuid references team_pay_runs(id) on delete set null,
  created_at timestamptz not null default now()
);
create index if not exists idx_team_expense_claims_status on team_expense_claims (status, created_at desc);

create table if not exists team_leave (
  id uuid primary key default gen_random_uuid(),
  employee_id uuid not null references team_pay_employees(id) on delete cascade,
  kind text not null default 'ANNUAL' check (kind in ('ANNUAL', 'SICK', 'FAMILY', 'UNPAID', 'MATERNITY', 'STUDY')),
  from_date date not null,
  to_date date not null,
  days numeric(5,1) not null check (days > 0),
  status text not null default 'REQUESTED' check (status in ('REQUESTED', 'APPROVED', 'DECLINED')),
  note text,
  requested_by text,
  decided_by text,
  decided_at timestamptz,
  created_at timestamptz not null default now(),
  check (to_date >= from_date)
);
create index if not exists idx_team_leave_employee on team_leave (employee_id, from_date desc);

create table if not exists team_documents (
  id uuid primary key default gen_random_uuid(),
  employee_id uuid not null references team_pay_employees(id) on delete cascade,
  kind text not null default 'CONTRACT' check (kind in ('CONTRACT', 'ID', 'TAX', 'BANK', 'QUALIFICATION', 'WARNING', 'OTHER')),
  title text not null,
  filename text not null,
  mime text not null,
  size_bytes integer not null,
  data bytea not null,
  signed_on date,
  expires_on date,
  uploaded_by text,
  created_at timestamptz not null default now()
);
create index if not exists idx_team_documents_employee on team_documents (employee_id, created_at desc);

create table if not exists company_assets (
  id uuid primary key default gen_random_uuid(),
  name text not null,
  kind text not null default 'OTHER' check (kind in ('LAPTOP', 'PHONE', 'TABLET', 'KIOSK', 'PRINTER', 'FURNITURE', 'VEHICLE', 'OTHER')),
  serial text,
  office_id uuid references company_offices(id) on delete set null,
  employee_id uuid references team_pay_employees(id) on delete set null,
  bought_on date,
  cost_cents bigint,
  status text not null default 'IN_USE' check (status in ('IN_USE', 'IN_STOCK', 'REPAIR', 'LOST', 'SOLD', 'RETIRED')),
  note text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

create table if not exists company_deadlines (
  id uuid primary key default gen_random_uuid(),
  title text not null,
  kind text not null default 'OTHER' check (kind in ('SARS', 'CIPC', 'LEASE', 'INSURANCE', 'RENEWAL', 'OTHER')),
  due_on date not null,               -- the next time it is due
  repeat text not null default 'NONE' check (repeat in ('NONE', 'MONTHLY', 'YEARLY')),
  remind_days integer not null default 7 check (remind_days between 0 and 90),
  office_id uuid references company_offices(id) on delete set null,
  note text,
  done_at timestamptz,                -- a one-off marked done
  created_at timestamptz not null default now()
);
