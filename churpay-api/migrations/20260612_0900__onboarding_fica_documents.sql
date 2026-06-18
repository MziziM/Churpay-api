alter table church_onboarding_requests
  add column if not exists representative_id_document bytea,
  add column if not exists representative_id_filename text,
  add column if not exists representative_id_mime text,
  add column if not exists proof_of_address_document bytea,
  add column if not exists proof_of_address_filename text,
  add column if not exists proof_of_address_mime text;

create index if not exists idx_church_onboarding_representative_id_uploaded
  on church_onboarding_requests ((representative_id_document is not null));

create index if not exists idx_church_onboarding_proof_of_address_uploaded
  on church_onboarding_requests ((proof_of_address_document is not null));
