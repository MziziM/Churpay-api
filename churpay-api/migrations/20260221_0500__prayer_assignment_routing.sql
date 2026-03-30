-- Prayer routing hardening:
-- - separates assignment routing from user role management
-- - keeps backward compatibility with legacy assigned_role/assigned_member_id fields
-- - enables scoped inbox filters by team/assignee/status

alter table if exists church_prayer_requests
  add column if not exists assigned_team text;

alter table if exists church_prayer_requests
  add column if not exists assigned_to_user_id uuid references members(id) on delete set null;

alter table if exists church_prayer_requests
  add column if not exists assigned_at timestamptz;

alter table if exists church_prayer_requests
  add column if not exists closed_at timestamptz;

alter table if exists church_prayer_requests
  alter column status set default 'NEW';

update church_prayer_requests
set status = 'NEW'
where status is null or btrim(status) = '';

update church_prayer_requests
set assigned_team = case
  when assigned_team is not null and btrim(assigned_team) <> '' then assigned_team
  when assigned_role = 'PASTOR' then 'PASTORAL'
  when assigned_role in ('PRAYER_TEAM', 'CARE_TEAM') then assigned_role
  else null
end
where assigned_team is null or btrim(assigned_team) = '';

update church_prayer_requests
set assigned_to_user_id = assigned_member_id
where assigned_to_user_id is null
  and assigned_member_id is not null;

update church_prayer_requests
set status = 'ASSIGNED'
where status = 'NEW'
  and (assigned_team is not null or assigned_to_user_id is not null);

alter table if exists church_prayer_requests
  drop constraint if exists church_prayer_requests_assigned_team_valid;

alter table if exists church_prayer_requests
  add constraint church_prayer_requests_assigned_team_valid
  check (
    assigned_team is null
    or assigned_team in ('PRAYER_TEAM', 'CARE_TEAM', 'PASTORAL')
  ) not valid;

alter table if exists church_prayer_requests
  validate constraint church_prayer_requests_assigned_team_valid;

create index if not exists idx_church_prayer_requests_inbox
  on church_prayer_requests (church_id, status, assigned_team, assigned_to_user_id, created_at desc);

create index if not exists idx_church_prayer_requests_assigned_to
  on church_prayer_requests (church_id, assigned_to_user_id, created_at desc);

-- Keep team assignment catalog compatible with legacy values while introducing PRAYER_TEAM_LEAD.
alter table if exists church_prayer_team_assignments
  drop constraint if exists church_prayer_team_assignments_role_valid;

update church_prayer_team_assignments
set team_role = 'PASTORAL'
where team_role = 'PASTOR';

alter table if exists church_prayer_team_assignments
  add constraint church_prayer_team_assignments_role_valid
  check (team_role in ('PASTORAL', 'PRAYER_TEAM', 'CARE_TEAM', 'PRAYER_TEAM_LEAD'))
  not valid;

alter table if exists church_prayer_team_assignments
  validate constraint church_prayer_team_assignments_role_valid;

-- Allow prayer team leads as a dedicated staff role.
alter table if exists members
  drop constraint if exists members_role_valid;

alter table if exists members
  add constraint members_role_valid
  check (role in ('member', 'admin', 'accountant', 'finance', 'pastor', 'volunteer', 'usher', 'teacher', 'prayer_team_lead'))
  not valid;

alter table if exists members
  validate constraint members_role_valid;
