create table if not exists church_workflow_audit (
 id uuid primary key default gen_random_uuid(), church_id uuid not null references churches(id) on delete cascade,
 actor_id uuid references members(id) on delete set null, action text not null, entity_id uuid,
 details jsonb not null default '{}', created_at timestamptz not null default now()
);
create table if not exists church_service_plans (
 service_id uuid primary key references church_services(id) on delete cascade,
 church_id uuid not null references churches(id) on delete cascade,
 items jsonb not null default '[]', rehearsal_at timestamptz, notes text,
 version integer not null default 1, updated_by uuid references members(id), updated_at timestamptz not null default now(),
 check(jsonb_typeof(items)='array')
);
create table if not exists church_plan_templates (
 id uuid primary key default gen_random_uuid(),church_id uuid not null references churches(id) on delete cascade,
 name text not null,items jsonb not null default '[]',notes text,version integer not null default 1,updated_at timestamptz not null default now(),check(jsonb_typeof(items)='array')
);
create table if not exists church_songs (
 id uuid primary key default gen_random_uuid(),church_id uuid not null references churches(id) on delete cascade,
 title text not null,author text,arrangements jsonb not null default '[]',license_reference text,
 version integer not null default 1,updated_at timestamptz not null default now(),check(jsonb_typeof(arrangements)='array')
);
create table if not exists ministry_member_blockouts (
 id uuid primary key default gen_random_uuid(),church_id uuid not null references churches(id) on delete cascade,
 member_pk uuid not null references members(id) on delete cascade,starts_at timestamptz not null,ends_at timestamptz not null,
 reason text,created_at timestamptz not null default now(),check(ends_at>starts_at)
);
create index if not exists ministry_blockouts_member on ministry_member_blockouts(church_id,member_pk,starts_at,ends_at);
create table if not exists ministry_replacement_requests (
 id uuid primary key default gen_random_uuid(),church_id uuid not null references churches(id) on delete cascade,
 assignment_id uuid not null references ministry_schedule_assignments(id) on delete cascade,
 member_pk uuid not null references members(id),reason text not null,status text not null default 'OPEN' check(status in ('OPEN','RESOLVED','CANCELLED')),
 replacement_member_pk uuid references members(id),resolved_by uuid references members(id),created_at timestamptz not null default now(),resolved_at timestamptz
);
create unique index if not exists ministry_replacement_open_unique on ministry_replacement_requests(assignment_id) where status='OPEN';
alter table ministry_schedules add column if not exists version integer not null default 1;
alter table ministry_schedule_assignments add column if not exists version integer not null default 1;
create or replace function readiness_schedule_window(schedule ministry_schedules) returns tstzrange language sql stable as $$
 select tstzrange(coalesce(s.starts_at,schedule.schedule_date::timestamp at time zone 'Africa/Johannesburg'),
 coalesce(s.ends_at,s.starts_at+interval '2 hours',(schedule.schedule_date+1)::timestamp at time zone 'Africa/Johannesburg'),'[)')
 from (select 1) seed left join church_services s on s.id=schedule.service_id;
$$;
create or replace function readiness_assignment_conflicts(church uuid, person uuid, target uuid)
returns table(kind text, detail text) language sql stable as $$
 select 'BLOCKOUT',coalesce(b.reason,'Unavailable') from ministry_member_blockouts b join ministry_schedules s on s.id=target
 where b.church_id=church and b.member_pk=person and tstzrange(b.starts_at,b.ends_at,'[)') && readiness_schedule_window(s)
 union all
 select 'ASSIGNMENT',other.title from ministry_schedule_assignments a join ministry_schedules other on other.id=a.schedule_id join ministry_schedules s on s.id=target
 where a.church_id=church and a.member_pk=person and a.schedule_id<>target and a.status in ('ASSIGNED','CONFIRMED') and other.status<>'CLOSED'
 and readiness_schedule_window(other) && readiness_schedule_window(s);
$$;
create or replace function enforce_readiness_assignment() returns trigger language plpgsql as $$
declare conflict text;
begin
 if new.status in ('ASSIGNED','CONFIRMED') then
  perform 1 from members where id=new.member_pk and church_id=new.church_id for update;
  if not found then raise exception 'Volunteer is not in this church'; end if;
  select detail into conflict from readiness_assignment_conflicts(new.church_id,new.member_pk,new.schedule_id) limit 1;
  if conflict is not null then raise exception 'Scheduling conflict: %',conflict using errcode='P0001'; end if;
 end if;
 if TG_OP='UPDATE' then new.version:=old.version+1; end if;
 return new;
end;
$$;
drop trigger if exists ministry_assignment_conflict_guard on ministry_schedule_assignments;
create trigger ministry_assignment_conflict_guard before insert or update on ministry_schedule_assignments for each row execute function enforce_readiness_assignment();
create table if not exists church_resources (
 id uuid primary key default gen_random_uuid(),church_id uuid not null references churches(id) on delete cascade,
 campus_id uuid references church_campuses(id),name text not null,kind text not null default 'ROOM' check(kind in ('ROOM','EQUIPMENT')),
 capacity integer check(capacity>0),approval_required boolean not null default true,active boolean not null default true,version integer not null default 1
);
create table if not exists church_resource_bookings (
 id uuid primary key default gen_random_uuid(),church_id uuid not null references churches(id) on delete cascade,
 resource_id uuid not null references church_resources(id),title text not null,starts_at timestamptz not null,ends_at timestamptz not null,
 status text not null default 'PENDING' check(status in ('PENDING','APPROVED','REJECTED','CANCELLED')),
 requested_by uuid references members(id),approved_by uuid references members(id),notes text,version integer not null default 1,
 created_at timestamptz not null default now(),check(ends_at>starts_at)
);
-- Resource row locks in the write transaction serialize approvals and overlapping requests.
create index if not exists church_resource_booking_window on church_resource_bookings(resource_id,starts_at,ends_at) where status in ('PENDING','APPROVED');
alter table church_household_children add column if not exists allergy_status text not null default 'UNKNOWN' check(allergy_status in ('UNKNOWN','NONE','RECORDED'));
alter table church_household_children add column if not exists allergy_notes text;
alter table church_household_children add column if not exists medical_notes text;
alter table church_household_children add column if not exists emergency_contact_name text;
alter table church_household_children add column if not exists emergency_contact_phone text;
alter table church_household_children add column if not exists room_id uuid references church_resources(id);
alter table church_household_children add column if not exists safety_version integer not null default 1;
alter table church_household_children add column if not exists collectors_reviewed_at timestamptz;
alter table church_children_checkins add column if not exists room_id uuid references church_resources(id);
create table if not exists church_child_collectors (
 id uuid primary key default gen_random_uuid(),church_id uuid not null references churches(id) on delete cascade,
 child_id uuid not null references church_household_children(id) on delete cascade,member_pk uuid not null references members(id),
 status text not null check(status in ('APPROVED','PROHIBITED')),reason text,updated_by uuid references members(id),updated_at timestamptz not null default now(),unique(child_id,member_pk)
);
