-- Multiple Paystack saved card authorizations per member.

create table if not exists member_payment_methods (
  id uuid primary key default gen_random_uuid(),
  member_id uuid not null references members(id) on delete cascade,
  provider text not null default 'paystack',
  authorization_code text not null,
  authorization_email text,
  authorization_signature text,
  card_type text,
  card_brand text,
  card_last4 text,
  card_exp_month text,
  card_exp_year text,
  is_default boolean not null default false,
  revoked_at timestamptz,
  last_used_at timestamptz,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

create unique index if not exists idx_member_payment_methods_provider_signature
  on member_payment_methods(provider, authorization_signature)
  where authorization_signature is not null and authorization_signature <> '';

create unique index if not exists idx_member_payment_methods_member_auth
  on member_payment_methods(member_id, provider, authorization_code);

create index if not exists idx_member_payment_methods_member_active
  on member_payment_methods(member_id, provider, is_default desc, created_at desc)
  where revoked_at is null;
