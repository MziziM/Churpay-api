-- External registrations for Church Life events (public link flow).

create extension if not exists pgcrypto;

create table if not exists church_event_external_registrations (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  event_id uuid not null references church_events(id) on delete cascade,
  full_name text not null,
  email text,
  phone text,
  status text not null default 'REGISTERED',
  source text not null default 'PUBLIC_LINK',
  ticket_payment_intent_id uuid references payment_intents(id) on delete set null,
  metadata jsonb not null default '{}'::jsonb,
  created_by uuid references members(id) on delete set null,
  updated_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint church_event_external_registrations_status_valid
    check (status in ('PENDING_PAYMENT', 'REGISTERED', 'CANCELLED'))
);

create index if not exists idx_church_event_external_registrations_event_status
  on church_event_external_registrations (church_id, event_id, status, created_at desc);

create index if not exists idx_church_event_external_registrations_contact
  on church_event_external_registrations (church_id, lower(coalesce(email, '')), coalesce(phone, ''), created_at desc);

create unique index if not exists uq_church_event_external_registrations_contact_event
  on church_event_external_registrations (
    church_id,
    event_id,
    lower(coalesce(email, '')),
    coalesce(phone, '')
  )
  where lower(coalesce(email, '')) <> '' or coalesce(phone, '') <> '';
