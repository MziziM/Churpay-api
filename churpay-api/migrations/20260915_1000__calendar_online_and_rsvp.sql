-- Online meetings and services, and members answering "I'm coming" before the day.
--
-- Until now a church could only type "Online" into the free-text venue, so nothing could show an online badge
-- or offer a way in. is_online plus online_url give the calendar, the app and the stream check-in something real
-- to read. Activities carry it and hand it to every service they create.
alter table church_calendar_activities add column if not exists is_online boolean not null default false;
alter table church_calendar_activities add column if not exists online_url text;

alter table church_services add column if not exists is_online boolean not null default false;
alter table church_services add column if not exists online_url text;

-- A member could already send an apology ("I cannot come", with a reason, which the office follows up).
-- There was no way to say yes. This records either answer for one service, one row per member, latest wins,
-- so the church gets a headcount before the day rather than a count of who did not come.
create table if not exists church_service_rsvps (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null,
  organization_id uuid,
  service_id uuid not null references church_services(id) on delete cascade,
  member_pk uuid not null,
  response text not null default 'COMING',   -- COMING | NOT_COMING
  guests integer not null default 0,         -- people they are bringing, beyond themselves
  note text,
  source text not null default 'APP',        -- APP | REMINDER | PORTAL
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint church_service_rsvps_response_check check (response in ('COMING','NOT_COMING')),
  constraint church_service_rsvps_guests_check check (guests >= 0 and guests <= 50)
);

-- one answer per member per service: a second answer updates the first
create unique index if not exists idx_church_service_rsvps_unique
  on church_service_rsvps (service_id, member_pk);
create index if not exists idx_church_service_rsvps_church_service
  on church_service_rsvps (church_id, service_id, response);
create index if not exists idx_church_service_rsvps_member
  on church_service_rsvps (member_pk, created_at desc);

-- the day-before reminder looks up services by date, and skips anyone who has already answered
create index if not exists idx_church_services_church_starts_at
  on church_services (church_id, starts_at)
  where published = true;
