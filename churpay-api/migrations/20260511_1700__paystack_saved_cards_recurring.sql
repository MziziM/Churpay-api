-- Paystack saved authorizations and recurring giving support.

alter table if exists members
  add column if not exists paystack_authorization_code text,
  add column if not exists paystack_authorization_email text,
  add column if not exists paystack_authorization_signature text,
  add column if not exists paystack_card_type text,
  add column if not exists paystack_card_brand text,
  add column if not exists paystack_card_last4 text,
  add column if not exists paystack_card_exp_month text,
  add column if not exists paystack_card_exp_year text,
  add column if not exists paystack_authorization_created_at timestamptz,
  add column if not exists paystack_authorization_revoked_at timestamptz;

create unique index if not exists idx_members_paystack_authorization_signature_unique
  on members(paystack_authorization_signature)
  where paystack_authorization_signature is not null and paystack_authorization_signature <> '';

alter table if exists recurring_givings
  add column if not exists provider text,
  add column if not exists paystack_authorization_code text,
  add column if not exists paystack_authorization_email text,
  add column if not exists paystack_authorization_signature text,
  add column if not exists paystack_last_reference text,
  add column if not exists last_error text;

create index if not exists idx_recurring_givings_paystack_due
  on recurring_givings(provider, status, next_billing_date)
  where provider = 'paystack';
