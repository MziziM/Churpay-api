-- Multi-campus foundation for ChurPay Growth (backward-compatible).

create extension if not exists pgcrypto;

create table if not exists church_campuses (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  name text not null,
  code text not null,
  status text not null default 'ACTIVE',
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

create unique index if not exists uq_campuses_church_code
  on church_campuses (church_id, code);

create unique index if not exists uq_campuses_church_name
  on church_campuses (church_id, lower(name));

create index if not exists idx_campuses_church_status
  on church_campuses (church_id, status, created_at desc);

alter table if exists church_campuses
  drop constraint if exists church_campuses_status_valid;

alter table if exists church_campuses
  add constraint church_campuses_status_valid
  check (status in ('ACTIVE', 'INACTIVE'))
  not valid;

alter table if exists church_campuses
  validate constraint church_campuses_status_valid;

alter table if exists church_services
  add column if not exists campus_id uuid references church_campuses(id) on delete set null;

alter table if exists church_events
  add column if not exists campus_id uuid references church_campuses(id) on delete set null;

alter table if exists church_checkins
  add column if not exists campus_id uuid references church_campuses(id) on delete set null;

alter table if exists church_attendance_records
  add column if not exists campus_id uuid references church_campuses(id) on delete set null;

alter table if exists church_followups
  add column if not exists campus_id uuid references church_campuses(id) on delete set null;

alter table if exists church_prayer_requests
  add column if not exists campus_id uuid references church_campuses(id) on delete set null;

alter table if exists church_children_checkins
  add column if not exists campus_id uuid references church_campuses(id) on delete set null;

create index if not exists idx_church_services_church_campus_created
  on church_services (church_id, campus_id, created_at desc);

create index if not exists idx_church_events_church_campus_created
  on church_events (church_id, campus_id, created_at desc);

create index if not exists idx_church_checkins_church_campus_created
  on church_checkins (church_id, campus_id, checked_in_at desc);

create index if not exists idx_church_attendance_records_church_campus_created
  on church_attendance_records (church_id, campus_id, created_at desc);

create index if not exists idx_church_followups_church_campus_created
  on church_followups (church_id, campus_id, created_at desc);

create index if not exists idx_church_prayer_requests_church_campus_created
  on church_prayer_requests (church_id, campus_id, created_at desc);

create index if not exists idx_church_children_checkins_church_campus_created
  on church_children_checkins (church_id, campus_id, checked_in_at desc);

insert into church_campuses (church_id, name, code, status)
select c.id, 'Main Campus', 'MAIN', 'ACTIVE'
from churches c
where not exists (
  select 1
  from church_campuses cc
  where cc.church_id = c.id
);
