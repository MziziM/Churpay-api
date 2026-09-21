-- Paying the Churpay subscription by invoice and EFT.
--
-- Until now a church could only pay for Growth or Church+ by card on Paystack. Bigger churches pay suppliers from an
-- invoice, by EFT, after a treasurer signs it off. A church (or the owner, for it) issues an invoice for the next
-- period of its plan; the church pays into Churpay's bank account with the invoice number as the reference; the owner
-- marks it paid, which extends the subscription exactly as a card payment does.

-- Who the invoice is from and where the money goes. One row; the owner fills it in from the owner portal.
create table if not exists platform_billing_settings (
  id smallint primary key default 1 check (id = 1),
  legal_name text,
  trading_name text,
  registration_number text,
  vat_number text,                                     -- when set, invoices are tax invoices and show the VAT in the price
  address text,
  contact_email text,
  contact_phone text,
  bank_name text,
  bank_account_holder text,
  bank_account_number text,
  bank_branch_code text,
  bank_account_type text,
  payment_terms_days integer not null default 7 check (payment_terms_days between 0 and 60),
  updated_by text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

create sequence if not exists church_subscription_invoice_seq start 1001;

create table if not exists church_subscription_invoices (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  invoice_number text not null unique,                 -- also the EFT payment reference
  plan_code text not null,
  period_start timestamptz not null,                   -- the period this invoice pays for
  period_end timestamptz not null,
  amount_cents integer not null check (amount_cents > 0),
  vat_cents integer not null default 0 check (vat_cents >= 0),   -- VAT inside amount_cents (prices include VAT)
  currency text not null default 'ZAR',
  status text not null default 'ISSUED' check (status in ('ISSUED', 'PAID', 'VOID')),
  issued_at timestamptz not null default now(),
  due_at timestamptz not null,
  bill_to jsonb not null default '{}'::jsonb,          -- the church as it was when the invoice was issued
  seller jsonb not null default '{}'::jsonb,           -- Churpay's details and bank account as they were then
  issued_by_type text not null default 'ADMIN',        -- ADMIN | SUPER | SYSTEM
  issued_by text,
  paid_at timestamptz,
  paid_amount_cents integer,
  paid_method text,                                    -- EFT | CASH_DEPOSIT | OTHER
  paid_reference text,                                 -- what showed on Churpay's bank statement
  paid_note text,
  paid_marked_by text,
  voided_at timestamptz,
  void_reason text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

-- One unpaid invoice per church at a time: asking again returns it (or replaces it when the plan changed).
create unique index if not exists idx_church_subscription_invoices_one_open
  on church_subscription_invoices (church_id)
  where status = 'ISSUED';

create index if not exists idx_church_subscription_invoices_church
  on church_subscription_invoices (church_id, issued_at desc);

create index if not exists idx_church_subscription_invoices_status
  on church_subscription_invoices (status, due_at);
