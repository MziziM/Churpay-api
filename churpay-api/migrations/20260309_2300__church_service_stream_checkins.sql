create table if not exists church_service_stream_checkins (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  service_id uuid not null references church_services(id) on delete cascade,
  member_pk uuid references members(id) on delete set null,
  attendee_type text not null default 'VISITOR',
  full_name text not null,
  phone text,
  email text,
  stream_platform text not null default 'OTHER',
  viewer_location text,
  source_label text,
  notes text,
  dedupe_key text not null,
  submitted_at timestamptz not null default now(),
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint church_service_stream_checkins_attendee_type_valid
    check (attendee_type in ('MEMBER', 'VISITOR')),
  constraint church_service_stream_checkins_unique
    unique (church_id, service_id, dedupe_key)
);

create index if not exists idx_church_service_stream_checkins_service
  on church_service_stream_checkins (church_id, service_id, submitted_at desc);

create index if not exists idx_church_service_stream_checkins_member
  on church_service_stream_checkins (member_pk, submitted_at desc);

create index if not exists idx_church_service_stream_checkins_platform
  on church_service_stream_checkins (church_id, service_id, stream_platform);

create index if not exists idx_church_service_stream_checkins_location
  on church_service_stream_checkins (church_id, service_id, viewer_location);
