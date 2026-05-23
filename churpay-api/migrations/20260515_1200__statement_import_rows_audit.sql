create table if not exists statement_import_rows (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  row_fingerprint text not null,
  file_name text,
  statement_date date not null,
  description text,
  reference text,
  income_amount numeric(14,2) not null default 0,
  expense_amount numeric(14,2) not null default 0,
  import_type text,
  review_status text,
  import_status text not null default 'SKIPPED',
  skip_reason text,
  fund_id uuid references funds(id) on delete set null,
  fund_name text,
  expense_category text,
  posted_payment_intent_id uuid references payment_intents(id) on delete set null,
  posted_expense_id uuid references church_expenses(id) on delete set null,
  imported_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint statement_import_rows_status_check
    check (import_status in ('POSTED','SKIPPED','DUPLICATE'))
);

create unique index if not exists idx_statement_import_rows_church_fingerprint
  on statement_import_rows (church_id, row_fingerprint);

create index if not exists idx_statement_import_rows_church_date_status
  on statement_import_rows (church_id, statement_date desc, import_status, updated_at desc);
