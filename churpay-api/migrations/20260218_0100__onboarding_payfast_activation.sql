-- Capture optional PayFast activation credentials during church onboarding.
-- Credentials are stored encrypted by the API layer.

alter table church_onboarding_requests
  add column if not exists payfast_connect_requested boolean not null default false;
alter table church_onboarding_requests
  add column if not exists payfast_merchant_id text;
alter table church_onboarding_requests
  add column if not exists payfast_merchant_key text;
alter table church_onboarding_requests
  add column if not exists payfast_passphrase text;
alter table church_onboarding_requests
  add column if not exists payfast_connect_status text;
alter table church_onboarding_requests
  add column if not exists payfast_connect_error text;
alter table church_onboarding_requests
  add column if not exists payfast_connected_at timestamptz;

alter table church_onboarding_requests
  add constraint church_onboarding_requests_payfast_connect_status_valid
    check (
      payfast_connect_status is null
      or payfast_connect_status in ('pending', 'connected', 'failed')
    ) not valid;
alter table church_onboarding_requests
  validate constraint church_onboarding_requests_payfast_connect_status_valid;

create index if not exists idx_church_onboarding_payfast_requested
  on church_onboarding_requests (payfast_connect_requested, created_at desc);

create index if not exists idx_church_onboarding_payfast_status
  on church_onboarding_requests (payfast_connect_status, updated_at desc);
