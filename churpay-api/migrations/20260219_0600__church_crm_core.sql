-- ChurPay Growth CRM core: member profiles, groups, follow-ups, and task board.

create extension if not exists pgcrypto;

create table if not exists church_member_profiles (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  member_pk uuid not null references members(id) on delete cascade,
  member_id text,
  household_name text,
  household_role text,
  ministry_tags jsonb not null default '[]'::jsonb,
  join_date date,
  consent_data boolean not null default false,
  consent_contact boolean not null default false,
  consent_updated_at timestamptz,
  notes text,
  created_by uuid references members(id) on delete set null,
  updated_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint church_member_profiles_unique_member unique (church_id, member_pk),
  constraint church_member_profiles_tags_array check (jsonb_typeof(ministry_tags) = 'array')
);

create index if not exists idx_church_member_profiles_church_join
  on church_member_profiles (church_id, join_date desc, created_at desc);

create index if not exists idx_church_member_profiles_member
  on church_member_profiles (member_pk);

create table if not exists church_groups (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  name text not null,
  code text,
  group_type text not null default 'MINISTRY',
  description text,
  leader_member_pk uuid references members(id) on delete set null,
  active boolean not null default true,
  created_by uuid references members(id) on delete set null,
  updated_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint church_groups_type_valid check (group_type in ('MINISTRY', 'SMALL_GROUP', 'SERVE_TEAM', 'CLASS', 'OTHER'))
);

create unique index if not exists idx_church_groups_church_name_unique
  on church_groups (church_id, lower(name));

create index if not exists idx_church_groups_church_active
  on church_groups (church_id, active, created_at desc);

create table if not exists church_group_members (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  group_id uuid not null references church_groups(id) on delete cascade,
  member_pk uuid not null references members(id) on delete cascade,
  member_id text,
  member_role text not null default 'MEMBER',
  joined_on date,
  active boolean not null default true,
  notes text,
  created_by uuid references members(id) on delete set null,
  updated_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint church_group_members_role_valid check (member_role in ('LEADER', 'ASSISTANT', 'MEMBER', 'VOLUNTEER')),
  constraint church_group_members_unique_member unique (group_id, member_pk)
);

create index if not exists idx_church_group_members_group
  on church_group_members (group_id, active, created_at desc);

create index if not exists idx_church_group_members_member
  on church_group_members (church_id, member_pk, active, created_at desc);

create table if not exists church_followups (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  member_pk uuid references members(id) on delete set null,
  member_id text,
  visitor_name text,
  visitor_contact text,
  service_id uuid references church_services(id) on delete set null,
  followup_type text not null default 'GENERAL',
  status text not null default 'OPEN',
  priority text not null default 'MEDIUM',
  title text not null,
  details text,
  assigned_member_id uuid references members(id) on delete set null,
  due_at timestamptz,
  completed_at timestamptz,
  closed_by uuid references members(id) on delete set null,
  notes text,
  created_by uuid references members(id) on delete set null,
  updated_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint church_followups_type_valid check (followup_type in ('VISITOR_CALL', 'PRAYER', 'COUNSELING', 'CARE', 'GENERAL')),
  constraint church_followups_status_valid check (status in ('OPEN', 'IN_PROGRESS', 'CLOSED', 'CANCELLED')),
  constraint church_followups_priority_valid check (priority in ('LOW', 'MEDIUM', 'HIGH', 'URGENT'))
);

create index if not exists idx_church_followups_church_status
  on church_followups (church_id, status, priority, due_at asc, created_at desc);

create index if not exists idx_church_followups_assigned
  on church_followups (church_id, assigned_member_id, status, created_at desc);

create index if not exists idx_church_followups_member
  on church_followups (church_id, member_pk, created_at desc);

create table if not exists church_followup_tasks (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  followup_id uuid not null references church_followups(id) on delete cascade,
  title text not null,
  description text,
  status text not null default 'TODO',
  assigned_member_id uuid references members(id) on delete set null,
  due_at timestamptz,
  completed_at timestamptz,
  completed_by uuid references members(id) on delete set null,
  created_by uuid references members(id) on delete set null,
  updated_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint church_followup_tasks_status_valid check (status in ('TODO', 'IN_PROGRESS', 'DONE', 'CANCELLED'))
);

create index if not exists idx_church_followup_tasks_followup
  on church_followup_tasks (followup_id, status, due_at asc, created_at asc);

create index if not exists idx_church_followup_tasks_church_status
  on church_followup_tasks (church_id, status, due_at asc, created_at desc);
