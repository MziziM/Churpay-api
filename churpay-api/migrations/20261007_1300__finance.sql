-- Finance tab in the owner portal (founder 2026-10-07): Churpay's own costs and funding next to the income it already
-- records, the bank balance to count cash from, and which funding-model path the projections follow.
create table if not exists finance_settings (
  id smallint primary key default 1 check (id = 1),
  opening_cash_cents bigint,
  opening_cash_date date,
  plan_path text not null default 'P' check (plan_path in ('S', 'F', 'P')),
  plan_rate text not null default '10' check (plan_rate in ('10', '7', '4', '2')),
  updated_by text,
  updated_at timestamptz not null default now()
);
insert into finance_settings (id) values (1) on conflict (id) do nothing;

create table if not exists finance_entries (
  id uuid primary key default gen_random_uuid(),
  kind text not null default 'COST' check (kind in ('COST', 'FUNDING')),
  category text not null,
  description text not null,
  supplier text,
  amount_cents bigint not null check (amount_cents > 0),
  spent_on date not null,
  recurring boolean not null default false,   -- a monthly cost: counts every month from spent_on until end_month
  end_month date,
  source text not null default 'MANUAL' check (source in ('MANUAL', 'BANK')),
  bank_ref text,                               -- date|amount|description of an imported bank line, so a re-import adds nothing
  note text,
  created_by text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);
create unique index if not exists uq_finance_entries_bank_ref on finance_entries (bank_ref) where bank_ref is not null;
create index if not exists idx_finance_entries_spent on finance_entries (spent_on desc);
