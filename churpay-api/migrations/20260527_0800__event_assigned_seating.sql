-- ChurPay Events: simple assigned seating for ticketed events.

alter table if exists church_events
  add column if not exists seating_mode text not null default 'GENERAL';

alter table if exists church_events
  add column if not exists seating_section_name text;

alter table if exists church_events
  add column if not exists seating_rows int;

alter table if exists church_events
  add column if not exists seating_seats_per_row int;

alter table if exists church_events
  add column if not exists seating_auto_assign boolean not null default true;

alter table if exists church_event_registrations
  add column if not exists seat_section text;

alter table if exists church_event_registrations
  add column if not exists seat_row text;

alter table if exists church_event_registrations
  add column if not exists seat_number int;

alter table if exists church_event_registrations
  add column if not exists seat_label text;

alter table if exists church_event_external_registrations
  add column if not exists seat_section text;

alter table if exists church_event_external_registrations
  add column if not exists seat_row text;

alter table if exists church_event_external_registrations
  add column if not exists seat_number int;

alter table if exists church_event_external_registrations
  add column if not exists seat_label text;

do $$
begin
  if to_regclass('public.church_events') is not null
     and not exists (
       select 1
       from pg_constraint
       where conname = 'church_events_seating_mode_valid'
         and conrelid = 'church_events'::regclass
     ) then
    alter table church_events
      add constraint church_events_seating_mode_valid
      check (seating_mode in ('GENERAL', 'ASSIGNED'));
  end if;
end $$;

do $$
begin
  if to_regclass('public.church_events') is not null
     and not exists (
       select 1
       from pg_constraint
       where conname = 'church_events_seating_shape_valid'
         and conrelid = 'church_events'::regclass
     ) then
    alter table church_events
      add constraint church_events_seating_shape_valid
      check (
        seating_mode <> 'ASSIGNED'
        or (
          coalesce(seating_rows, 0) between 1 and 200
          and coalesce(seating_seats_per_row, 0) between 1 and 500
        )
      );
  end if;
end $$;

create table if not exists church_event_seat_assignments (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  event_id uuid not null references church_events(id) on delete cascade,
  registration_kind text not null check (registration_kind in ('MEMBER', 'EXTERNAL')),
  member_registration_id uuid references church_event_registrations(id) on delete cascade,
  external_registration_id uuid references church_event_external_registrations(id) on delete cascade,
  seat_section text not null default 'General',
  seat_row text,
  seat_number int,
  seat_label text not null,
  created_at timestamptz not null default now(),
  constraint church_event_seat_assignment_registration_check
    check (
      (registration_kind = 'MEMBER' and member_registration_id is not null and external_registration_id is null)
      or
      (registration_kind = 'EXTERNAL' and external_registration_id is not null and member_registration_id is null)
    )
);

create unique index if not exists uq_church_event_seat_assignments_member
  on church_event_seat_assignments (member_registration_id)
  where member_registration_id is not null;

create unique index if not exists uq_church_event_seat_assignments_external
  on church_event_seat_assignments (external_registration_id)
  where external_registration_id is not null;

create unique index if not exists uq_church_event_seat_assignments_position
  on church_event_seat_assignments (event_id, seat_section, seat_row, seat_number)
  where seat_row is not null and seat_number is not null;

create index if not exists idx_church_event_seat_assignments_event
  on church_event_seat_assignments (church_id, event_id, created_at asc);
