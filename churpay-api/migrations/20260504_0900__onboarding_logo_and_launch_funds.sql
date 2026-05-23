alter table church_onboarding_requests
  add column if not exists church_logo_document bytea,
  add column if not exists church_logo_filename text,
  add column if not exists church_logo_mime text,
  add column if not exists launch_funds jsonb not null default '["general","tithe"]'::jsonb;

create index if not exists idx_church_onboarding_launch_funds
  on church_onboarding_requests using gin (launch_funds);
