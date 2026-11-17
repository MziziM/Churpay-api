-- Finance › Books (founder 2026-11-18, 'Yes, build it'): the accountant's own code for an account. An account with no
-- row keeps Churpay's default code (src/finance-books.js bookAccounts).
create table if not exists finance_account_codes (
  key text primary key,
  code text not null,
  updated_by text,
  updated_at timestamptz not null default now()
);
