-- Store donor tax identifiers needed to prepare Section 18A IT3(d) exports.

alter table if exists church_member_profiles
  add column if not exists tax_reference text,
  add column if not exists identification_number text;

alter table if exists church_donors
  add column if not exists tax_reference text,
  add column if not exists identification_number text,
  add column if not exists address_line1 text,
  add column if not exists address_line2 text,
  add column if not exists suburb text,
  add column if not exists city text,
  add column if not exists province text,
  add column if not exists postal_code text,
  add column if not exists country text;

alter table if exists church_tax_certificates
  add column if not exists donor_tax_reference text,
  add column if not exists donor_identification_number text,
  add column if not exists donor_address text;

create index if not exists idx_church_member_profiles_tax_reference
  on church_member_profiles (church_id, tax_reference)
  where tax_reference is not null and btrim(tax_reference) <> '';

create index if not exists idx_church_donors_tax_reference
  on church_donors (church_id, tax_reference)
  where tax_reference is not null and btrim(tax_reference) <> '';
