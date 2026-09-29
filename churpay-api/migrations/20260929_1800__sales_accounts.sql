-- Denominations and networks in the CRM: one account (a head office, a bishop, a network) with its congregations as
-- ordinary leads underneath. Commission still follows each church; the account shows the whole deal at once.
create table if not exists sales_accounts (
  id uuid primary key default gen_random_uuid(),
  name text not null,
  kind text not null default 'DENOMINATION' check (kind in ('DENOMINATION', 'NETWORK')),
  contact_name text,
  contact_role text,
  phone text,
  email text,
  area text,
  expected_churches integer check (expected_churches between 0 and 100000),
  notes text,
  owner_email text,                                  -- founder by default: denominations are key accounts
  created_by text not null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

create unique index if not exists idx_sales_accounts_name on sales_accounts (lower(name));

alter table sales_leads add column if not exists account_id uuid references sales_accounts(id) on delete set null;
create index if not exists idx_sales_leads_account on sales_leads (account_id) where account_id is not null;
