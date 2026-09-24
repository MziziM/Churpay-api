-- Branches stage 3 (founder 2026-09-24): a branch that banks separately connects its own bank account, so its
-- gifts settle there (a Paystack subaccount per branch). Branches without one keep using the church's account.
alter table church_campuses add column if not exists paystack_subaccount_code text;
alter table church_campuses add column if not exists paystack_connected boolean not null default false;
alter table church_campuses add column if not exists paystack_connected_at timestamptz;
alter table church_campuses add column if not exists paystack_settlement_bank text;
alter table church_campuses add column if not exists paystack_account_last4 text;
alter table church_campuses add column if not exists paystack_account_name text;
create unique index if not exists uq_church_campuses_paystack_subaccount
  on church_campuses (paystack_subaccount_code) where paystack_subaccount_code is not null;

-- which branch account a payout came from (null = the church's own account)
alter table church_payouts add column if not exists campus_id uuid references church_campuses(id) on delete set null;
create index if not exists idx_church_payouts_church_campus on church_payouts (church_id, campus_id);
