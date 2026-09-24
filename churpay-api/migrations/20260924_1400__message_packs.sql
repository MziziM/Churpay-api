-- Extra WhatsApp/SMS messages a church buys when its plan's monthly messages run out (founder 2026-09-24).
-- Paid now (card through Paystack, or an EFT invoice the owner marks paid); bought messages never expire and are
-- used only after the plan's messages for the month are gone.

create table if not exists church_message_topups (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  pack_code text not null,
  units integer not null check (units > 0),
  amount_cents integer not null check (amount_cents > 0),
  currency text not null default 'ZAR',
  status text not null default 'PENDING' check (status in ('PENDING', 'PAID', 'FAILED', 'CANCELLED')),
  method text not null check (method in ('CARD', 'EFT')),
  reference text not null unique,          -- the Paystack reference (CPMSG-...) or the invoice number
  invoice_id uuid,
  checkout_url text,
  provider_payment_id text,
  paid_at timestamptz,
  created_by uuid,
  low_alerted_at timestamptz,              -- "your bought messages are nearly used" email sent
  empty_alerted_at timestamptz,            -- "your bought messages are used up" email sent
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);
create index if not exists idx_church_message_topups_church on church_message_topups (church_id, status, created_at desc);

-- how many bought messages each month used (the plan's messages are used first)
alter table church_message_usage add column if not exists credits_used integer not null default 0;

-- a message pack can be paid by EFT on the same invoices as the plan; a church may have one open of each
alter table church_subscription_invoices add column if not exists kind text not null default 'PLAN';
alter table church_subscription_invoices add column if not exists topup_id uuid;
alter table church_subscription_invoices drop constraint if exists church_subscription_invoices_kind_valid;
alter table church_subscription_invoices add constraint church_subscription_invoices_kind_valid check (kind in ('PLAN', 'MESSAGE_PACK'));
drop index if exists idx_church_subscription_invoices_one_open;
create unique index if not exists idx_church_subscription_invoices_one_open_kind
  on church_subscription_invoices (church_id, kind)
  where status = 'ISSUED';
