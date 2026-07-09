create table if not exists church_liabilities (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  name text not null,
  category text,
  liability_type text not null default 'OTHER',
  creditor_name text,
  reference text,
  description text,
  original_amount numeric(14,2) not null default 0 check (original_amount >= 0),
  outstanding_amount numeric(14,2) not null default 0 check (outstanding_amount >= 0),
  issue_date date,
  due_date date,
  status text not null default 'OPEN',
  notes text,
  created_by uuid references members(id) on delete set null,
  updated_by uuid references members(id) on delete set null,
  settled_at timestamptz,
  settled_by uuid references members(id) on delete set null,
  settle_reason text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint church_liabilities_type_check check (liability_type in (
    'LOAN',
    'UNPAID_BILL',
    'TAX',
    'PAYROLL',
    'DEPOSIT_HELD',
    'HIRE_PURCHASE',
    'SUPPLIER',
    'OTHER'
  )),
  constraint church_liabilities_status_check check (status in (
    'OPEN',
    'CURRENT',
    'OVERDUE',
    'PARTIAL',
    'PAID',
    'SETTLED',
    'WRITTEN_OFF'
  ))
);

create index if not exists idx_church_liabilities_church_status
  on church_liabilities(church_id, status, due_date desc, created_at desc);

create index if not exists idx_church_liabilities_church_category
  on church_liabilities(church_id, category);

create index if not exists idx_church_liabilities_due_date
  on church_liabilities(church_id, due_date)
  where status in ('OPEN', 'CURRENT', 'OVERDUE', 'PARTIAL');

create table if not exists church_liability_audit_logs (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  liability_id uuid not null references church_liabilities(id) on delete cascade,
  action text not null,
  actor_id uuid references members(id) on delete set null,
  before_data jsonb,
  after_data jsonb,
  reason text,
  created_at timestamptz not null default now(),
  constraint church_liability_audit_action_check check (action in (
    'CREATE',
    'UPDATE',
    'SETTLE',
    'WRITE_OFF',
    'RESTORE'
  ))
);

create index if not exists idx_church_liability_audit_logs_liability
  on church_liability_audit_logs(church_id, liability_id, created_at desc);
