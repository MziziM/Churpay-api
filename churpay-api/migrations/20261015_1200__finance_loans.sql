-- Loans register (founder 2026-10-15: 'what happens if the equipment in the office is bought by loans' → 'yes build
-- loan register'). A loan is money in (not income); each repayment splits into interest (a cost) and capital (paying
-- the loan down: cash out, not a cost). What is still owed shows in Finance, the Board and the investor pack.
create table if not exists finance_loans (
  id uuid primary key default gen_random_uuid(),
  lender text not null,
  purpose text,
  principal_cents bigint not null check (principal_cents > 0),
  rate_bp int not null default 0 check (rate_bp >= 0 and rate_bp <= 10000), -- yearly interest: 1150 = 11.5%
  term_months int check (term_months is null or term_months between 1 and 600),
  instalment_cents bigint check (instalment_cents is null or instalment_cents > 0),
  received_on date not null,
  first_payment_on date,
  -- CHURPAY: the money came into Churpay's bank. SUPPLIER: the lender paid the seller directly (a phone or laptop on
  -- credit): the purchase counts as a cost on the day, so cash does not move until the repayments.
  paid_to text not null default 'CHURPAY' check (paid_to in ('CHURPAY', 'SUPPLIER')),
  cost_category text,
  auto_pay boolean not null default true, -- a debit order: each month's repayment is recorded by itself on its date
  status text not null default 'ACTIVE' check (status in ('ACTIVE', 'PAID_OFF')),
  note text,
  created_by text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

create table if not exists finance_loan_payments (
  id uuid primary key default gen_random_uuid(),
  loan_id uuid not null references finance_loans(id) on delete cascade,
  paid_on date not null,
  due_on date, -- the instalment it pays (debit-order payments); empty for an extra payment
  amount_cents bigint not null check (amount_cents > 0),
  interest_cents bigint not null default 0 check (interest_cents >= 0),
  capital_cents bigint not null check (capital_cents >= 0),
  source text not null default 'MANUAL' check (source in ('MANUAL', 'SCHEDULE')),
  note text,
  created_by text,
  created_at timestamptz not null default now(),
  check (interest_cents + capital_cents = amount_cents)
);
create unique index if not exists finance_loan_payments_due_once on finance_loan_payments (loan_id, due_on) where due_on is not null;
create index if not exists finance_loan_payments_paid_on on finance_loan_payments (paid_on);

-- equipment bought with a loan
alter table company_assets add column if not exists loan_id uuid references finance_loans(id) on delete set null;
