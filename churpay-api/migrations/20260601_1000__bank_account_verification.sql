alter table church_bank_accounts
  add column if not exists verification_status text not null default 'pending',
  add column if not exists verification_provider text,
  add column if not exists verified_account_name text,
  add column if not exists verified_account_number text,
  add column if not exists verified_bank_code text,
  add column if not exists verified_at timestamptz,
  add column if not exists verification_error text;

alter table church_onboarding_bank_accounts
  add column if not exists verification_status text not null default 'pending',
  add column if not exists verification_provider text,
  add column if not exists verified_account_name text,
  add column if not exists verified_account_number text,
  add column if not exists verified_bank_code text,
  add column if not exists verified_at timestamptz,
  add column if not exists verification_error text;
