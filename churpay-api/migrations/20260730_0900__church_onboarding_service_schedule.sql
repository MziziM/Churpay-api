alter table if exists church_onboarding_requests
  add column if not exists service_schedule jsonb not null default '[]'::jsonb;

alter table if exists church_onboarding_requests
  drop constraint if exists church_onboarding_requests_service_schedule_array_chk;

alter table if exists church_onboarding_requests
  add constraint church_onboarding_requests_service_schedule_array_chk
  check (jsonb_typeof(service_schedule) = 'array') not valid;

alter table if exists church_onboarding_requests
  validate constraint church_onboarding_requests_service_schedule_array_chk;
