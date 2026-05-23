alter table church_onboarding_requests
  add column if not exists church_address_line1 text,
  add column if not exists church_address_line2 text,
  add column if not exists church_city text,
  add column if not exists church_province text,
  add column if not exists church_postal_code text,
  add column if not exists church_country text not null default 'South Africa',
  add column if not exists church_contact_name text,
  add column if not exists church_contact_phone text,
  add column if not exists church_contact_email text,
  add column if not exists pastor_full_name text,
  add column if not exists pastor_phone text,
  add column if not exists pastor_email text;

create index if not exists idx_church_onboarding_contact_email
  on church_onboarding_requests (lower(church_contact_email));

create index if not exists idx_church_onboarding_pastor_email
  on church_onboarding_requests (lower(pastor_email));

alter table churches
  add column if not exists address_line1 text,
  add column if not exists address_line2 text,
  add column if not exists city text,
  add column if not exists province text,
  add column if not exists postal_code text,
  add column if not exists country text,
  add column if not exists contact_name text,
  add column if not exists contact_phone text,
  add column if not exists contact_email text,
  add column if not exists pastor_full_name text,
  add column if not exists pastor_phone text,
  add column if not exists pastor_email text;

create index if not exists idx_churches_contact_email
  on churches (lower(contact_email));

create index if not exists idx_churches_pastor_email
  on churches (lower(pastor_email));
