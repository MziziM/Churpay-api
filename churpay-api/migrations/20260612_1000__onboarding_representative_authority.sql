alter table church_onboarding_requests
  add column if not exists representative_authority_type text,
  add column if not exists representative_authority_confirmed_at timestamptz,
  add column if not exists representative_authorization_document bytea,
  add column if not exists representative_authorization_filename text,
  add column if not exists representative_authorization_mime text;

alter table if exists church_onboarding_requests
  drop constraint if exists church_onboarding_requests_representative_authority_type_chk;

alter table if exists church_onboarding_requests
  add constraint church_onboarding_requests_representative_authority_type_chk
    check (
      representative_authority_type is null
      or representative_authority_type in ('listed_on_registration', 'authorized_by_resolution')
    ) not valid;

alter table if exists church_onboarding_requests
  validate constraint church_onboarding_requests_representative_authority_type_chk;

create index if not exists idx_church_onboarding_representative_authority_type
  on church_onboarding_requests (representative_authority_type, created_at desc);
