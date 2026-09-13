-- Household invites for people who are not on Churpay yet: matched to a member by phone when they join.
create table if not exists church_household_invites (
  id uuid primary key default gen_random_uuid(),
  household_id uuid not null references church_households(id) on delete cascade,
  church_id uuid not null,
  phone_digits text not null,
  display_name text,
  role text not null default 'MEMBER',
  status text not null default 'PENDING',   -- PENDING | MATCHED | CANCELLED
  invited_by uuid,
  matched_member_pk uuid,
  matched_at timestamptz,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);
create index if not exists idx_church_household_invites_phone on church_household_invites (church_id, phone_digits, status);
create index if not exists idx_church_household_invites_household on church_household_invites (household_id, status);
