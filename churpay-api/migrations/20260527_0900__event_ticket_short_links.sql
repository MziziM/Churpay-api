-- Short redirect links for event ticket delivery over SMS/WhatsApp.

create table if not exists church_event_ticket_links (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  event_id uuid not null references church_events(id) on delete cascade,
  registration_kind text not null check (registration_kind in ('MEMBER','EXTERNAL')),
  member_registration_id uuid references church_event_registrations(id) on delete cascade,
  external_registration_id uuid references church_event_external_registrations(id) on delete cascade,
  ticket_code text not null,
  ticket_token text not null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint church_event_ticket_links_registration_check check (
    (registration_kind = 'MEMBER' and member_registration_id is not null and external_registration_id is null)
    or
    (registration_kind = 'EXTERNAL' and external_registration_id is not null and member_registration_id is null)
  )
);

create unique index if not exists uq_church_event_ticket_links_code
  on church_event_ticket_links (ticket_code);

create unique index if not exists uq_church_event_ticket_links_member_registration
  on church_event_ticket_links (member_registration_id)
  where member_registration_id is not null;

create unique index if not exists uq_church_event_ticket_links_external_registration
  on church_event_ticket_links (external_registration_id)
  where external_registration_id is not null;

create index if not exists idx_church_event_ticket_links_event
  on church_event_ticket_links (church_id, event_id, created_at desc);
