-- Bank inbox (founder 2026-09-24): statement lines wait here until someone sorts them, the church keeps its own list
-- of categories, and "always use this category for MAKRO" is remembered for the whole church instead of one browser.

create table if not exists church_finance_categories (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  kind text not null check (kind in ('EXPENSE', 'INCOME')),
  group_name text not null default 'Running',
  name text not null,
  active boolean not null default true,
  sort_order integer not null default 0,
  created_by uuid,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);
create unique index if not exists church_finance_categories_name_uidx
  on church_finance_categories (church_id, kind, lower(name));

create table if not exists church_statement_rules (
  church_id uuid not null references churches(id) on delete cascade,
  match_key text not null,
  kind text not null check (kind in ('EXPENSE', 'INCOME')),
  category text,
  fund_id uuid,
  label text,
  updated_by uuid,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  primary key (church_id, match_key)
);

create table if not exists statement_inbox_rows (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  line_key text not null,
  file_name text,
  bank_account_id uuid,
  statement_date date,
  description text,
  reference text,
  income_amount numeric(14, 2) not null default 0,
  expense_amount numeric(14, 2) not null default 0,
  balance numeric(14, 2),
  status text not null default 'NEW' check (status in ('NEW', 'POSTED', 'DISMISSED')),
  created_by uuid,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);
create unique index if not exists statement_inbox_rows_line_uidx on statement_inbox_rows (church_id, line_key);
create index if not exists statement_inbox_rows_open_idx on statement_inbox_rows (church_id, status, statement_date desc);

comment on table statement_inbox_rows is
  'Bank statement lines waiting to be sorted. Posting through /admin/statement-imports marks a line POSTED by line_key.';
