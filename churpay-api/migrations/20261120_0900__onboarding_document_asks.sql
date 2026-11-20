-- A sign-up document that is not okay: who asked the church to send it again, why, and when the new file came
-- (founder 2026-11-20). One email can ask for several documents; they share the link (token_hash).
create table if not exists church_onboarding_document_asks (
  id uuid primary key default gen_random_uuid(),
  request_id uuid not null references church_onboarding_requests(id) on delete cascade,
  document_type text not null,
  reason_code text not null,
  reason text not null,
  note text,
  token_hash text not null,
  asked_by text not null,
  asked_at timestamptz not null default now(),
  expires_at timestamptz not null,
  email_ok boolean,
  uploads integer not null default 0,
  received_at timestamptz,
  received_filename text,
  replaced_at timestamptz
);
create index if not exists church_onboarding_document_asks_request_idx on church_onboarding_document_asks (request_id, asked_at desc);
create index if not exists church_onboarding_document_asks_token_idx on church_onboarding_document_asks (token_hash);
