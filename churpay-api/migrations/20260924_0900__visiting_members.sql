-- A Churpay member visiting another church checks in with their own identity instead of being typed in again.
--
-- The visiting church never points at the home church's record. It keeps a thin visitor row of its own (name only)
-- linked to the person's real record, so every existing attendance list, export and follow-up in the visiting church
-- reads only what that church holds — and a second visit reuses the same row instead of making another.
alter table members add column if not exists linked_member_pk uuid references members(id) on delete set null;

create unique index if not exists idx_members_church_linked_member
  on members (church_id, linked_member_pk)
  where linked_member_pk is not null;

-- One row per "is this you?" asked at a kiosk, and per pass scanned. member_pk is null when the typed number matched
-- nobody: the kiosk gets the same answer either way, so it cannot learn who is on Churpay.
create table if not exists visiting_checkin_requests (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  service_id uuid not null,
  member_pk uuid references members(id) on delete cascade,
  method text not null default 'ASK',                  -- ASK (typed number, answered on their phone) | PASS (scanned)
  status text not null default 'PENDING',              -- PENDING | CONFIRMED | DECLINED | EXPIRED
  allow_contact boolean not null default false,        -- the visiting church may have their number for a follow-up call
  visitor_member_pk uuid references members(id) on delete set null,
  checkin_id uuid,
  asked_at timestamptz not null default now(),
  created_by uuid,
  created_at timestamptz not null default now(),
  expires_at timestamptz not null default now() + interval '10 minutes',
  responded_at timestamptz
);

create index if not exists idx_visiting_requests_member
  on visiting_checkin_requests (member_pk, created_at desc)
  where member_pk is not null;

create index if not exists idx_visiting_requests_church
  on visiting_checkin_requests (church_id, created_at desc);
