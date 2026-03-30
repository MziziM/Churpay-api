-- Extend church member CRM profiles with richer contact + household emergency detail.

alter table church_member_profiles
  add column if not exists alternate_phone text,
  add column if not exists whatsapp_number text,
  add column if not exists occupation text,
  add column if not exists emergency_contact_name text,
  add column if not exists emergency_contact_phone text,
  add column if not exists emergency_contact_relation text;

create index if not exists idx_church_member_profiles_alt_phone
  on church_member_profiles (church_id, alternate_phone)
  where alternate_phone is not null;

create index if not exists idx_church_member_profiles_whatsapp
  on church_member_profiles (church_id, whatsapp_number)
  where whatsapp_number is not null;
