-- Batch 3 (founder 2026-10-09, "build all by batches"): 1. Paystack's own record of each gift's fee and of Churpay's
-- share, pulled nightly, so a gift where Paystack paid Churpay less than we booked is seen; 2. a staff member may
-- approve money actions up to a limit the owner sets (marking an invoice paid, writing one off, paying a rep's
-- commission month), each one on the owner's Today.
alter table transactions add column if not exists paystack_fee_cents integer;
alter table transactions add column if not exists paystack_our_share_cents integer;
alter table transactions add column if not exists paystack_checked_at timestamptz;
create index if not exists transactions_paystack_unchecked_idx on transactions (created_at) where provider = 'paystack' and paystack_checked_at is null;
alter table company_staff add column if not exists approve_limit_cents bigint not null default 0 check (approve_limit_cents >= 0);
