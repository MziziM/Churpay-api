alter table church_onboarding_requests
  add column if not exists bank_proof_freshness_confirmed_at timestamptz;

create index if not exists idx_church_onboarding_bank_proof_freshness_confirmed_at
  on church_onboarding_requests (bank_proof_freshness_confirmed_at);
