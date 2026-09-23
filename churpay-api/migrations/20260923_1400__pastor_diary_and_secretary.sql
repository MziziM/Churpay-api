-- Pastors' diaries and the Secretary role.
-- A pastor's engagements (weddings, hospital visits, guest preaching). Each one is PRIVATE (the pastor, the
-- secretary and admins) or PUBLIC (members see it in the app). Private by default: nothing reaches members by accident.
-- office_notes are for the pastor and the office only and are never sent to members.

alter table members
  drop constraint if exists members_role_valid;

alter table members
  add constraint members_role_valid
  check (
    role in (
      'member',
      'admin',
      'accountant',
      'finance',
      'pastor',
      'kids_team',
      'connect_group_leader',
      'comms',
      'volunteer',
      'usher',
      'teacher',
      'prayer_team_lead',
      'secretary'
    )
  ) not valid;

alter table members
  validate constraint members_role_valid;

create table if not exists church_pastor_engagements (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  pastor_member_pk uuid not null references members(id) on delete cascade,
  title text not null,
  starts_on date not null,
  start_time time,
  end_time time,
  venue text,
  is_online boolean not null default false,
  online_url text,
  visibility text not null default 'PRIVATE',
  office_notes text,
  status text not null default 'ACTIVE',
  created_by uuid references members(id) on delete set null,
  updated_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint church_pastor_engagements_visibility_valid check (visibility in ('PUBLIC', 'PRIVATE')),
  constraint church_pastor_engagements_status_valid check (status in ('ACTIVE', 'CANCELLED'))
);

create index if not exists church_pastor_engagements_church_day_idx
  on church_pastor_engagements (church_id, starts_on);

create index if not exists church_pastor_engagements_pastor_day_idx
  on church_pastor_engagements (pastor_member_pk, starts_on);
