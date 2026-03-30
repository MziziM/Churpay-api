-- Extend Church CRM member profiles with address details.

alter table if exists church_member_profiles
  add column if not exists address_line1 text,
  add column if not exists address_line2 text,
  add column if not exists suburb text,
  add column if not exists city text,
  add column if not exists province text,
  add column if not exists postal_code text,
  add column if not exists country text;

create index if not exists idx_church_member_profiles_city
  on church_member_profiles (church_id, lower(coalesce(city, '')));
