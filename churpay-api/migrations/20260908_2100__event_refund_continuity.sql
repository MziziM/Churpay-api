create table church_event_refund_requests (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  event_id uuid not null references church_events(id) on delete cascade,
  registration_id uuid references church_event_registrations(id) on delete set null,
  member_pk uuid references members(id) on delete set null,
  payment_intent_id uuid not null unique references payment_intents(id),
  amount numeric(12,2) not null check(amount>0),
  status text not null default 'REQUESTED' check(status in ('REQUESTED','SUBMITTING','SUBMITTED','COMPLETED','NEEDS_REVIEW')),
  provider_reference text,
  provider_result jsonb,
  failure_reason text,
  requested_at timestamptz not null default now(),
  started_at timestamptz,
  updated_at timestamptz not null default now()
);
create index event_refund_requests_queue on church_event_refund_requests(church_id,status,requested_at);
