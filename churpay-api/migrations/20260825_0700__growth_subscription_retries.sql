-- Retry failed ChurPay Growth subscription renewals after 3 and 6 days.

alter table church_subscriptions
  add column if not exists renewal_retry_cycle_at timestamptz,
  add column if not exists renewal_retry_count int not null default 0,
  add column if not exists renewal_next_retry_at timestamptz,
  add column if not exists renewal_last_retry_at timestamptz,
  add column if not exists renewal_last_retry_error text;

alter table church_subscriptions
  drop constraint if exists church_subscriptions_renewal_retry_count_valid;

alter table church_subscriptions
  add constraint church_subscriptions_renewal_retry_count_valid
  check (renewal_retry_count between 0 and 2);

create index if not exists idx_church_subscriptions_renewal_retry_due
  on church_subscriptions (renewal_next_retry_at)
  where status in ('PAST_DUE', 'GRACE')
    and provider = 'paystack'
    and renewal_next_retry_at is not null;
