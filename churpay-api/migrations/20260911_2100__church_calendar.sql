-- Church calendar (2026-09-11): the year's activities per church. Activities of kind SERVICE create
-- church_services rows automatically (Sundays already come from the weekly service schedule).
create table if not exists church_calendar_activities (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  organization_id uuid,
  campus_id uuid,
  title text not null,
  kind text not null default 'EVENT',
  starts_on date not null,
  ends_on date,
  start_time text,
  end_time text,
  venue text,
  notes text,
  recurrence text not null default 'NONE',
  recurrence_until date,
  creates_service boolean not null default false,
  visible_to_members boolean not null default true,
  status text not null default 'ACTIVE',
  created_by uuid,
  updated_by uuid,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint church_calendar_activities_kind_check check (kind in ('SERVICE','EVENT','MEETING','OUTREACH','CAMP','CONFERENCE','HOLIDAY','OTHER')),
  constraint church_calendar_activities_recurrence_check check (recurrence in ('NONE','WEEKLY','MONTHLY','YEARLY')),
  constraint church_calendar_activities_status_check check (status in ('ACTIVE','CANCELLED','DELETED'))
);
create index if not exists idx_church_calendar_activities_church_date on church_calendar_activities (church_id, starts_on);

alter table church_services add column if not exists calendar_activity_id uuid references church_calendar_activities(id) on delete set null;
create index if not exists idx_church_services_calendar_activity on church_services (calendar_activity_id) where calendar_activity_id is not null;
