-- ChurPay Growth Church Life features:
-- services, check-ins, apologies, prayer inbox/workflow, events, and member_id support.

create extension if not exists pgcrypto;

alter table members
  add column if not exists member_id text;

create unique index if not exists idx_members_member_id_unique
  on members (member_id)
  where member_id is not null and member_id <> '';

create index if not exists idx_members_church_member_id
  on members (church_id, member_id);

create table if not exists church_member_id_counters (
  church_id uuid primary key references churches(id) on delete cascade,
  last_value integer not null default 0,
  updated_at timestamptz not null default now()
);

create table if not exists church_services (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  service_name text not null,
  service_date date not null,
  starts_at timestamptz,
  ends_at timestamptz,
  location text,
  notes text,
  published boolean not null default true,
  created_by uuid references members(id) on delete set null,
  updated_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint church_services_time_window check (ends_at is null or starts_at is null or ends_at >= starts_at)
);

create index if not exists idx_church_services_church_date
  on church_services (church_id, service_date desc, created_at desc);

create index if not exists idx_church_services_church_published
  on church_services (church_id, published, service_date desc);

create table if not exists church_checkins (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  service_id uuid not null references church_services(id) on delete cascade,
  member_pk uuid not null references members(id) on delete cascade,
  member_id text,
  method text not null default 'TAP',
  checked_in_at timestamptz not null default now(),
  created_by uuid references members(id) on delete set null,
  notes text,
  constraint church_checkins_method_valid check (method in ('TAP', 'QR', 'USHER')),
  constraint church_checkins_unique_member_per_service unique (service_id, member_pk)
);

create index if not exists idx_church_checkins_church_service
  on church_checkins (church_id, service_id, checked_in_at desc);

create index if not exists idx_church_checkins_member
  on church_checkins (member_pk, checked_in_at desc);

create table if not exists church_apologies (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  service_id uuid not null references church_services(id) on delete cascade,
  member_pk uuid not null references members(id) on delete cascade,
  member_id text,
  reason text,
  message text,
  status text not null default 'SUBMITTED',
  resolved_by uuid references members(id) on delete set null,
  resolved_at timestamptz,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint church_apologies_status_valid check (status in ('SUBMITTED', 'ACKNOWLEDGED')),
  constraint church_apologies_unique_member_per_service unique (service_id, member_pk)
);

create index if not exists idx_church_apologies_church_service
  on church_apologies (church_id, service_id, created_at desc);

create index if not exists idx_church_apologies_member
  on church_apologies (member_pk, created_at desc);

create table if not exists church_prayer_team_assignments (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  member_pk uuid not null references members(id) on delete cascade,
  team_role text not null,
  active boolean not null default true,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint church_prayer_team_assignments_role_valid check (team_role in ('PASTOR', 'PRAYER_TEAM', 'CARE_TEAM')),
  constraint church_prayer_team_assignments_unique unique (church_id, member_pk, team_role)
);

create index if not exists idx_church_prayer_assignments_church_role
  on church_prayer_team_assignments (church_id, team_role, active);

create table if not exists church_prayer_requests (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  member_pk uuid not null references members(id) on delete cascade,
  member_id text,
  category text not null default 'GENERAL',
  visibility text not null default 'RESTRICTED',
  subject text,
  message text not null,
  status text not null default 'NEW',
  assigned_role text,
  assigned_member_id uuid references members(id) on delete set null,
  assigned_at timestamptz,
  closed_by uuid references members(id) on delete set null,
  closed_at timestamptz,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint church_prayer_requests_category_valid check (
    category in ('GENERAL', 'HEALTH', 'FAMILY', 'FINANCIAL', 'GRIEF', 'MENTAL_HEALTH', 'ADDICTION', 'THANKSGIVING', 'OTHER')
  ),
  constraint church_prayer_requests_visibility_valid check (visibility in ('RESTRICTED', 'TEAM_ONLY', 'CHURCH')),
  constraint church_prayer_requests_status_valid check (status in ('NEW', 'ASSIGNED', 'IN_PROGRESS', 'CLOSED')),
  constraint church_prayer_requests_assigned_role_valid check (
    assigned_role is null or assigned_role in ('PASTOR', 'PRAYER_TEAM', 'CARE_TEAM')
  )
);

create index if not exists idx_church_prayer_requests_church_status
  on church_prayer_requests (church_id, status, created_at desc);

create index if not exists idx_church_prayer_requests_assigned
  on church_prayer_requests (church_id, assigned_role, assigned_member_id, created_at desc);

create table if not exists church_events (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  title text not null,
  description text,
  starts_at timestamptz not null,
  ends_at timestamptz,
  venue text,
  poster_url text,
  poster_data_url text,
  status text not null default 'DRAFT',
  notify_on_publish boolean not null default true,
  published_at timestamptz,
  reminder_sent_at timestamptz,
  created_by uuid references members(id) on delete set null,
  updated_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint church_events_status_valid check (status in ('DRAFT', 'PUBLISHED', 'CANCELLED')),
  constraint church_events_time_window check (ends_at is null or ends_at >= starts_at)
);

create index if not exists idx_church_events_church_status_start
  on church_events (church_id, status, starts_at asc);

