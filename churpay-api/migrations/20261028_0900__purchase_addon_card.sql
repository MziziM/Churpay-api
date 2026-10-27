-- Purchase add-on paid by card (founder 2026-10-27: "allow card payment"). A Paystack checkout to Churpay's own account
-- (reference CPADD-…) pays the open add-on invoice; the card is kept so renewals are charged by themselves.
create table if not exists church_addon_card_payments (
  reference text primary key,
  church_id uuid not null references churches(id) on delete cascade,
  invoice_id uuid not null references church_subscription_invoices(id) on delete cascade,
  amount_cents int not null check (amount_cents > 0),
  status text not null default 'PENDING' check (status in ('PENDING', 'PAID', 'FAILED')),
  saved_card boolean not null default false,
  checkout_url text,
  provider_payment_id text,
  created_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  paid_at timestamptz
);
create index if not exists idx_church_addon_card_payments_church on church_addon_card_payments (church_id, created_at desc);

alter table church_addons
  add column if not exists card_authorization text,
  add column if not exists card_email text,
  add column if not exists card_brand text,
  add column if not exists card_last4 text,
  add column if not exists card_exp text;
