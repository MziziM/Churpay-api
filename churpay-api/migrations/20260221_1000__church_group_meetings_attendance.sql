-- Church Life Small Groups: meetings and attendance tracking.

create extension if not exists pgcrypto;

create table if not exists church_group_meetings (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  group_id uuid not null references church_groups(id) on delete cascade,
  meeting_date date not null,
  starts_at timestamptz,
  ends_at timestamptz,
  location text,
  notes text,
  status text not null default 'SCHEDULED',
  created_by uuid references members(id) on delete set null,
  updated_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint church_group_meetings_status_valid check (status in ('SCHEDULED', 'COMPLETED', 'CANCELLED')),
  constraint church_group_meetings_time_order check (ends_at is null or starts_at is null or ends_at >= starts_at)
);

create index if not exists idx_church_group_meetings_group_date
  on church_group_meetings (group_id, meeting_date desc, created_at desc);

create index if not exists idx_church_group_meetings_church_status
  on church_group_meetings (church_id, status, meeting_date desc, created_at desc);

create table if not exists church_group_attendance (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  group_id uuid not null references church_groups(id) on delete cascade,
  meeting_id uuid not null references church_group_meetings(id) on delete cascade,
  member_pk uuid not null references members(id) on delete cascade,
  member_id text,
  status text not null default 'PRESENT',
  notes text,
  marked_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint church_group_attendance_status_valid check (status in ('PRESENT', 'ABSENT', 'LATE', 'EXCUSED')),
  constraint church_group_attendance_unique_member unique (meeting_id, member_pk)
);

create index if not exists idx_church_group_attendance_meeting
  on church_group_attendance (meeting_id, status, created_at asc);

create index if not exists idx_church_group_attendance_group
  on church_group_attendance (church_id, group_id, status, created_at desc);

create index if not exists idx_church_group_attendance_member
  on church_group_attendance (church_id, member_pk, created_at desc);
