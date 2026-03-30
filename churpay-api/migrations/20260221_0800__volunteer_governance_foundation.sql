-- Phase 3 foundation: volunteer governance + rota scheduling.
-- Backward compatible: additive tables only.

create extension if not exists pgcrypto;

create table if not exists church_ministries (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  campus_id uuid references church_campuses(id) on delete set null,
  name text not null,
  code text,
  description text,
  active boolean not null default true,
  created_by uuid references members(id) on delete set null,
  updated_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

create unique index if not exists uq_church_ministries_church_name
  on church_ministries (church_id, lower(name));

create unique index if not exists uq_church_ministries_church_code
  on church_ministries (church_id, lower(code))
  where code is not null and btrim(code) <> '';

create index if not exists idx_church_ministries_church_active
  on church_ministries (church_id, active, created_at desc);

create index if not exists idx_church_ministries_church_campus
  on church_ministries (church_id, campus_id, created_at desc);

create table if not exists church_ministry_roles (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  ministry_id uuid not null references church_ministries(id) on delete cascade,
  role_name text not null,
  default_term_months int not null default 12,
  responsibilities_template jsonb not null default '[]'::jsonb,
  active boolean not null default true,
  created_by uuid references members(id) on delete set null,
  updated_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint church_ministry_roles_default_term_months_valid check (default_term_months >= 1 and default_term_months <= 120)
);

create unique index if not exists uq_church_ministry_roles_name
  on church_ministry_roles (church_id, ministry_id, lower(role_name));

create index if not exists idx_church_ministry_roles_church_active
  on church_ministry_roles (church_id, ministry_id, active, created_at desc);

create table if not exists volunteer_role_terms (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  member_pk uuid not null references members(id) on delete cascade,
  member_id text,
  ministry_id uuid not null references church_ministries(id) on delete cascade,
  ministry_role_id uuid not null references church_ministry_roles(id) on delete cascade,
  start_date date not null,
  end_date date,
  term_length_months int not null,
  status text not null default 'ACTIVE',
  end_reason text,
  attendance_rate numeric(5,2),
  reliability_rate numeric(5,2),
  training_completed boolean not null default false,
  system_rating text,
  manual_review_score numeric(5,2),
  performance_notes text,
  reviewed_by uuid references members(id) on delete set null,
  reviewed_at timestamptz,
  created_by uuid references members(id) on delete set null,
  updated_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint volunteer_role_terms_status_valid check (status in ('ACTIVE', 'REVIEW_DUE', 'ENDED', 'RENEWED')),
  constraint volunteer_role_terms_end_reason_valid check (
    end_reason is null or end_reason in ('PROMOTED', 'ENDED', 'NON_RENEWED')
  ),
  constraint volunteer_role_terms_term_length_valid check (term_length_months >= 1 and term_length_months <= 120),
  constraint volunteer_role_terms_date_window_valid check (end_date is null or end_date >= start_date),
  constraint volunteer_role_terms_attendance_rate_valid check (
    attendance_rate is null or (attendance_rate >= 0 and attendance_rate <= 100)
  ),
  constraint volunteer_role_terms_reliability_rate_valid check (
    reliability_rate is null or (reliability_rate >= 0 and reliability_rate <= 100)
  ),
  constraint volunteer_role_terms_manual_score_valid check (
    manual_review_score is null or (manual_review_score >= 0 and manual_review_score <= 100)
  ),
  constraint volunteer_role_terms_system_rating_valid check (
    system_rating is null
    or system_rating in ('NORMAL', 'HIGH', 'OVERLOAD', 'HEALTHY', 'NEEDS_ATTENTION', 'AT_RISK')
  )
);

-- Prevent overlapping active terms for same member/ministry.
create unique index if not exists uq_volunteer_terms_member_ministry_open
  on volunteer_role_terms (church_id, member_pk, ministry_id)
  where status in ('ACTIVE', 'REVIEW_DUE');

create index if not exists idx_volunteer_terms_church_status_end
  on volunteer_role_terms (church_id, status, end_date asc nulls last, created_at desc);

create index if not exists idx_volunteer_terms_church_member
  on volunteer_role_terms (church_id, member_pk, created_at desc);

create index if not exists idx_volunteer_terms_church_role
  on volunteer_role_terms (church_id, ministry_role_id, status, created_at desc);

create table if not exists ministry_schedules (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  campus_id uuid references church_campuses(id) on delete set null,
  ministry_id uuid not null references church_ministries(id) on delete cascade,
  service_id uuid references church_services(id) on delete set null,
  schedule_date date not null,
  title text not null,
  notes text,
  status text not null default 'DRAFT',
  created_by uuid references members(id) on delete set null,
  updated_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint ministry_schedules_status_valid check (status in ('DRAFT', 'PUBLISHED', 'CLOSED'))
);

create index if not exists idx_ministry_schedules_church_date
  on ministry_schedules (church_id, schedule_date desc, created_at desc);

create index if not exists idx_ministry_schedules_church_ministry
  on ministry_schedules (church_id, ministry_id, schedule_date desc);

create index if not exists idx_ministry_schedules_church_campus
  on ministry_schedules (church_id, campus_id, schedule_date desc);

create table if not exists ministry_schedule_assignments (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  schedule_id uuid not null references ministry_schedules(id) on delete cascade,
  member_pk uuid not null references members(id) on delete cascade,
  member_id text,
  ministry_role_id uuid references church_ministry_roles(id) on delete set null,
  status text not null default 'ASSIGNED',
  assigned_by uuid references members(id) on delete set null,
  responded_at timestamptz,
  served_at timestamptz,
  notes text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint ministry_schedule_assignments_status_valid check (
    status in ('ASSIGNED', 'CONFIRMED', 'DECLINED', 'NO_SHOW', 'SERVED')
  )
);

create unique index if not exists uq_ministry_schedule_assignments_schedule_member
  on ministry_schedule_assignments (schedule_id, member_pk);

create index if not exists idx_ministry_schedule_assignments_church_status
  on ministry_schedule_assignments (church_id, status, created_at desc);

create index if not exists idx_ministry_schedule_assignments_member
  on ministry_schedule_assignments (church_id, member_pk, created_at desc);

create index if not exists idx_ministry_schedule_assignments_schedule_status
  on ministry_schedule_assignments (schedule_id, status, created_at desc);
