-- Finance gaps, step 6a (founder 2026-11-10): the church's own chart of accounts, expense and income categories posted
-- to its accounts, and manual journals (opening balances, adjustments). src/general-ledger.js, src/routes.finance-close.js.
-- Gifts, expenses, payouts and refunds still post themselves from their records; journals add what has no record.

create table if not exists church_gl_accounts (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  code text not null,
  name text not null,
  type text not null check (type in ('ASSET', 'LIABILITY', 'EQUITY', 'INCOME', 'EXPENSE')),
  churpay_code text,
  active boolean not null default true,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);
create unique index if not exists uq_church_gl_accounts_code on church_gl_accounts (church_id, lower(code));
create unique index if not exists uq_church_gl_accounts_churpay on church_gl_accounts (church_id, churpay_code) where churpay_code is not null;

-- an expense or other-income category posts to one of the church's accounts (Electricity → 5100 Electricity)
create table if not exists church_gl_category_accounts (
  church_id uuid not null references churches(id) on delete cascade,
  kind text not null check (kind in ('EXPENSE', 'INCOME')),
  category text not null,
  account_id uuid not null references church_gl_accounts(id) on delete cascade,
  updated_at timestamptz not null default now()
);
create unique index if not exists uq_church_gl_category_accounts on church_gl_category_accounts (church_id, kind, lower(category));

create table if not exists church_gl_journals (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  ref text not null,
  journal_date date not null,
  kind text not null default 'MANUAL' check (kind in ('MANUAL', 'OPENING', 'REVERSAL')),
  description text not null,
  reverses_id uuid references church_gl_journals(id) on delete set null,
  created_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now()
);
create unique index if not exists uq_church_gl_journals_ref on church_gl_journals (church_id, ref);
create index if not exists idx_church_gl_journals_church_date on church_gl_journals (church_id, journal_date);

create table if not exists church_gl_journal_lines (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  journal_id uuid not null references church_gl_journals(id) on delete cascade,
  account_id uuid not null references church_gl_accounts(id) on delete restrict,
  debit numeric(14,2) not null default 0 check (debit >= 0),
  credit numeric(14,2) not null default 0 check (credit >= 0),
  fund_id uuid references funds(id) on delete set null,
  memo text,
  constraint church_gl_journal_lines_one_side check ((debit > 0 and credit = 0) or (credit > 0 and debit = 0))
);
create index if not exists idx_church_gl_journal_lines_journal on church_gl_journal_lines (journal_id);
create index if not exists idx_church_gl_journal_lines_account on church_gl_journal_lines (church_id, account_id);

-- a posted journal is never edited or removed: it is reversed by another journal; closed books cover journals too
create or replace function church_gl_journal_fixed() returns trigger
language plpgsql as $$
begin
  raise exception 'A posted journal cannot be changed or removed. Reverse it with a new journal.' using errcode = 'CPL02';
end;
$$;
drop trigger if exists trg_church_gl_journals_fixed on church_gl_journals;
create trigger trg_church_gl_journals_fixed before update or delete on church_gl_journals
  for each row when (pg_trigger_depth() = 0) execute function church_gl_journal_fixed();
drop trigger if exists trg_church_gl_journal_lines_fixed on church_gl_journal_lines;
create trigger trg_church_gl_journal_lines_fixed before update or delete on church_gl_journal_lines
  for each row when (pg_trigger_depth() = 0) execute function church_gl_journal_fixed();

drop trigger if exists trg_church_gl_journals_period_lock on church_gl_journals;
create trigger trg_church_gl_journals_period_lock
  before insert on church_gl_journals
  for each row execute function church_finance_lock_guard('journal_date', '{}');
