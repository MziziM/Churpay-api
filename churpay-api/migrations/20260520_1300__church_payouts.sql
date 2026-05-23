-- Phase 1.5: Paystack payout visibility and reconciliation.
-- Additive and idempotent: records provider settlements without mutating donations.

create extension if not exists pgcrypto;

create table if not exists church_payouts (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  paystack_transfer_id text,
  paystack_transfer_code text,
  amount_zar numeric(14,2) not null,
  platform_fee_amount numeric(14,2) not null default 0,
  net_to_church_amount numeric(14,2) not null,
  currency text not null default 'ZAR',
  status text not null,
  failure_reason text,
  bank_name text,
  bank_account_last4 text,
  recipient_name text,
  settlement_date date,
  initiated_at timestamptz,
  settled_at timestamptz,
  paystack_event_json jsonb,
  source text not null default 'WEBHOOK',
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint church_payouts_amount_nonnegative check (amount_zar >= 0),
  constraint church_payouts_platform_fee_nonnegative check (platform_fee_amount >= 0),
  constraint church_payouts_net_nonnegative check (net_to_church_amount >= 0),
  constraint church_payouts_status_valid check (status in ('PENDING','SUCCESS','FAILED','REVERSED','UNKNOWN')),
  constraint church_payouts_source_valid check (source in ('WEBHOOK','POLLER','MANUAL'))
);

create index if not exists idx_church_payouts_church_settlement
  on church_payouts (church_id, settlement_date desc nulls last, created_at desc);

create index if not exists idx_church_payouts_status_created
  on church_payouts (status, created_at desc);

create unique index if not exists uq_church_payouts_transfer_id
  on church_payouts (paystack_transfer_id)
  where paystack_transfer_id is not null;

create unique index if not exists uq_church_payouts_transfer_code
  on church_payouts (paystack_transfer_code)
  where paystack_transfer_code is not null;

create table if not exists church_payout_transactions (
  id uuid primary key default gen_random_uuid(),
  payout_id uuid not null references church_payouts(id) on delete cascade,
  transaction_id uuid not null references transactions(id) on delete cascade,
  amount_share_zar numeric(14,2) not null,
  created_at timestamptz not null default now(),
  constraint church_payout_transactions_amount_nonnegative check (amount_share_zar >= 0),
  constraint church_payout_transactions_unique unique (payout_id, transaction_id)
);

create index if not exists idx_church_payout_transactions_transaction
  on church_payout_transactions (transaction_id);

create table if not exists payout_reconciliation_logs (
  id uuid primary key default gen_random_uuid(),
  church_id uuid references churches(id) on delete set null,
  run_at timestamptz not null default now(),
  checked_payouts int not null default 0,
  drift_count int not null default 0,
  drift_amount_zar numeric(14,2) not null default 0,
  details_json jsonb,
  severity text,
  constraint payout_reconciliation_logs_severity_valid check (severity in ('OK','WARN','ALERT'))
);

do $$
begin
  if not exists (
    select 1
    from information_schema.columns
    where table_schema = 'public'
      and table_name = 'churches'
      and column_name = 'payout_email_recipients'
  ) then
    alter table churches add column payout_email_recipients text[];
  end if;
end$$;
