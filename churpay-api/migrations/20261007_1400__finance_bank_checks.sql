-- Finance, second pass (founder 2026-10-07: "build" points 1, 2 and 4): month-end bank balances, so the cash Churpay
-- works out is checked against the bank, and the Paystack card-fee rate used to cost card income (subscriptions and
-- message packs paid by card). Church gifts never pass through Churpay's account: they go straight to each church.
create table if not exists finance_bank_balances (
  id uuid primary key default gen_random_uuid(),
  on_date date not null unique,
  balance_cents bigint not null,
  note text,
  created_by text,
  created_at timestamptz not null default now()
);
-- the opening balance entered before becomes the first check-in
insert into finance_bank_balances (on_date, balance_cents, note, created_by)
select opening_cash_date, opening_cash_cents, 'Opening balance', updated_by from finance_settings
where id = 1 and opening_cash_date is not null and opening_cash_cents is not null
on conflict (on_date) do nothing;

alter table finance_settings add column if not exists card_fee_bp integer not null default 290 check (card_fee_bp between 0 and 1000);
alter table finance_settings add column if not exists card_fee_fixed_cents integer not null default 100 check (card_fee_fixed_cents between 0 and 1000);
alter table finance_settings add column if not exists card_fee_vat boolean not null default true;
