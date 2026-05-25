create table if not exists cash_batches (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  batch_date date not null default current_date,
  title text,
  coverage_start date,
  coverage_end date,
  status text not null default 'OPEN',
  notes text,
  created_by uuid references members(id) on delete set null,
  closed_by uuid references members(id) on delete set null,
  closed_at timestamptz,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint cash_batches_status_check check (status in ('OPEN','CLOSED','VOID'))
);

create index if not exists idx_cash_batches_church_date
  on cash_batches (church_id, batch_date desc, created_at desc);

create index if not exists idx_cash_batches_church_status
  on cash_batches (church_id, status, batch_date desc);

create table if not exists cash_batch_items (
  id uuid primary key default gen_random_uuid(),
  batch_id uuid not null references cash_batches(id) on delete cascade,
  church_id uuid not null references churches(id) on delete cascade,
  payment_intent_id uuid not null references payment_intents(id) on delete restrict,
  amount numeric(14,2) not null,
  created_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  constraint cash_batch_items_amount_positive check (amount > 0),
  constraint cash_batch_items_unique_intent unique (payment_intent_id)
);

create index if not exists idx_cash_batch_items_batch
  on cash_batch_items (batch_id, created_at desc);

create index if not exists idx_cash_batch_items_church
  on cash_batch_items (church_id, created_at desc);

create table if not exists cash_deposits (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  batch_id uuid references cash_batches(id) on delete set null,
  deposit_date date not null default current_date,
  amount numeric(14,2) not null,
  bank_reference text,
  source_account_name text,
  coverage_start date,
  coverage_end date,
  status text not null default 'DRAFT',
  notes text,
  created_by uuid references members(id) on delete set null,
  reconciled_by uuid references members(id) on delete set null,
  reconciled_at timestamptz,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint cash_deposits_amount_positive check (amount > 0),
  constraint cash_deposits_status_check check (status in ('DRAFT','RECONCILING','RECONCILED','VOID'))
);

create index if not exists idx_cash_deposits_church_date
  on cash_deposits (church_id, deposit_date desc, created_at desc);

create index if not exists idx_cash_deposits_church_status
  on cash_deposits (church_id, status, deposit_date desc);

create index if not exists idx_cash_deposits_batch
  on cash_deposits (batch_id, deposit_date desc);

create table if not exists cash_deposit_items (
  id uuid primary key default gen_random_uuid(),
  deposit_id uuid not null references cash_deposits(id) on delete cascade,
  church_id uuid not null references churches(id) on delete cascade,
  payment_intent_id uuid not null references payment_intents(id) on delete restrict,
  amount numeric(14,2) not null,
  created_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  constraint cash_deposit_items_amount_positive check (amount > 0),
  constraint cash_deposit_items_unique_intent unique (payment_intent_id)
);

create index if not exists idx_cash_deposit_items_deposit
  on cash_deposit_items (deposit_id, created_at desc);

create index if not exists idx_cash_deposit_items_church
  on cash_deposit_items (church_id, created_at desc);

create table if not exists cash_deposit_allocations (
  id uuid primary key default gen_random_uuid(),
  deposit_id uuid not null references cash_deposits(id) on delete cascade,
  church_id uuid not null references churches(id) on delete cascade,
  allocation_type text not null default 'UNRECORDED_CASH',
  amount numeric(14,2) not null,
  fund_id uuid references funds(id) on delete set null,
  payment_intent_id uuid references payment_intents(id) on delete set null,
  transaction_id uuid references transactions(id) on delete set null,
  donor_name text,
  donor_phone text,
  donor_email text,
  description text,
  created_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  constraint cash_deposit_allocations_amount_check check (
    (allocation_type = 'ADJUSTMENT' and amount <> 0)
    or (allocation_type <> 'ADJUSTMENT' and amount > 0)
  ),
  constraint cash_deposit_allocations_type_check check (
    allocation_type in ('UNRECORDED_CASH','DONOR_GIVING','OTHER_GIVING','ADJUSTMENT')
  )
);

create index if not exists idx_cash_deposit_allocations_deposit
  on cash_deposit_allocations (deposit_id, created_at desc);

create index if not exists idx_cash_deposit_allocations_church
  on cash_deposit_allocations (church_id, created_at desc);
