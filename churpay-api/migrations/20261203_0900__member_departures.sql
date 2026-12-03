-- Deceased and left church (founder 2026-12-03: "i want to add deceased and left church button on members and tab").
-- A church marks a member as DECEASED or LEFT; they move off the members list into "Deceased & left", and
-- "Return to members" undoes it. One open mark per church and person (returned_at is null); a returned mark is kept
-- as history. The member record itself is never deleted or moved (members.church_id is untouched).
-- `done` keeps what Churpay did when the mark was made (recurring gifts cancelled and any that could not be,
-- follow-ups closed, roster places and teams), so the church can see it later.
-- New table only: no existing row is read or changed. Safe to run again.
create table if not exists member_departures (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  member_pk uuid not null references members(id) on delete cascade,
  kind text not null,
  departed_on date not null,
  note text,
  recorded_by uuid references members(id) on delete set null,
  recorded_at timestamptz not null default now(),
  returned_at timestamptz,
  returned_by uuid references members(id) on delete set null,
  done jsonb not null default '{}'::jsonb,
  constraint member_departures_kind_check check (kind in ('DECEASED', 'LEFT')),
  constraint member_departures_note_length check (note is null or char_length(note) <= 200)
);

create unique index if not exists uq_member_departures_open
  on member_departures (church_id, member_pk)
  where returned_at is null;

create index if not exists idx_member_departures_church_open
  on member_departures (church_id, departed_on desc, recorded_at desc, id desc)
  where returned_at is null;

create index if not exists idx_member_departures_member
  on member_departures (member_pk, church_id)
  where returned_at is null;
