-- Phase 2.2: donor model for multi-church giving without creating membership.

create extension if not exists pgcrypto;

create table if not exists church_donors (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  full_name text,
  email text,
  phone text,
  first_given_at timestamptz not null default now(),
  last_given_at timestamptz not null default now(),
  giving_count integer not null default 0,
  total_given_amount numeric(14,2) not null default 0,
  last_payment_intent_id uuid references payment_intents(id) on delete set null,
  last_transaction_id uuid references transactions(id) on delete set null,
  last_source text,
  notes text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint church_donors_identity_required check (
    coalesce(nullif(btrim(email), ''), nullif(btrim(phone), '')) is not null
  ),
  constraint church_donors_giving_count_nonnegative check (giving_count >= 0),
  constraint church_donors_total_nonnegative check (total_given_amount >= 0)
);

create unique index if not exists uq_church_donors_email
  on church_donors (church_id, lower(email))
  where email is not null and btrim(email) <> '';

create unique index if not exists uq_church_donors_phone
  on church_donors (church_id, phone)
  where phone is not null and btrim(phone) <> '';

create index if not exists idx_church_donors_church_last_given
  on church_donors (church_id, last_given_at desc, created_at desc);

create index if not exists idx_church_donors_church_source_last
  on church_donors (church_id, last_source, last_given_at desc);

-- Extend payment intent source list for authenticated cross-church giving.
do $$
begin
  if exists (
    select 1
    from pg_constraint
    where conname = 'payment_intents_source_check'
      and conrelid = 'payment_intents'::regclass
  ) then
    alter table payment_intents drop constraint payment_intents_source_check;
  end if;
exception
  when undefined_table then
    null;
end
$$;

do $$
begin
  if to_regclass('public.payment_intents') is not null then
    alter table payment_intents
      add constraint payment_intents_source_check
      check (
        source is null
        or source in (
          'DIRECT_APP',
          'PUBLIC_GIVE',
          'SHARE_LINK',
          'CASH',
          'RECURRING',
          'SAVED_CARD',
          'CHURPAY_GROWTH_SUBSCRIPTION',
          'EXTERNAL_GIVE'
        )
      );
  end if;
exception
  when duplicate_object then
    null;
  when undefined_table then
    null;
end
$$;
