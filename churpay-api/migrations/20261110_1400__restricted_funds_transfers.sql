-- Finance gaps, step 2 (founder 2026-11-10): restricted funds, an expense paid from a fund, moving money between funds,
-- and the balance sheet that shows restricted and unrestricted money (src/routes.finance-close.js, the workbook).

alter table funds add column if not exists restricted boolean not null default false;
alter table funds add column if not exists purpose text;

-- An expense typed in can now say which fund paid it (before, only a bank statement line could give it a fund).
alter table church_expenses add column if not exists fund_id uuid references funds(id) on delete set null;
create index if not exists idx_church_expenses_fund on church_expenses (church_id, fund_id) where fund_id is not null;

create table if not exists church_fund_transfers (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  from_fund_id uuid not null references funds(id) on delete restrict,
  to_fund_id uuid not null references funds(id) on delete restrict,
  amount numeric(14,2) not null check (amount > 0),
  transfer_date date not null default current_date,
  reason text not null,
  status text not null default 'ACTIVE' check (status in ('ACTIVE', 'VOIDED')),
  created_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  voided_by uuid references members(id) on delete set null,
  voided_at timestamptz,
  void_reason text,
  constraint church_fund_transfers_two_funds check (from_fund_id <> to_fund_id)
);
create index if not exists idx_church_fund_transfers_church_date on church_fund_transfers (church_id, transfer_date desc);

-- Closed books (step 1) cover transfers too.
drop trigger if exists trg_church_fund_transfers_period_lock on church_fund_transfers;
create trigger trg_church_fund_transfers_period_lock
  before insert or update or delete on church_fund_transfers
  for each row execute function church_finance_lock_guard(
    'transfer_date', '{amount,from_fund_id,to_fund_id,status}');
