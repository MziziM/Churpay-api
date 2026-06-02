-- Persist weekly Connect Group schedule settings so future linked services can be
-- created ahead of time for app check-in, apologies, and reminders.

alter table if exists church_groups
  add column if not exists meeting_day_of_week int,
  add column if not exists meeting_start_time text,
  add column if not exists meeting_duration_minutes int not null default 90,
  add column if not exists auto_create_meetings boolean not null default false,
  add column if not exists auto_create_weeks_ahead int not null default 8;

alter table if exists church_groups
  drop constraint if exists church_groups_meeting_day_of_week_valid;

alter table if exists church_groups
  add constraint church_groups_meeting_day_of_week_valid
  check (meeting_day_of_week is null or meeting_day_of_week between 0 and 6);

alter table if exists church_groups
  drop constraint if exists church_groups_meeting_duration_valid;

alter table if exists church_groups
  add constraint church_groups_meeting_duration_valid
  check (meeting_duration_minutes between 15 and 360);

alter table if exists church_groups
  drop constraint if exists church_groups_auto_create_weeks_valid;

alter table if exists church_groups
  add constraint church_groups_auto_create_weeks_valid
  check (auto_create_weeks_ahead between 1 and 26);

create index if not exists idx_church_groups_weekly_auto_create
  on church_groups (church_id, active, auto_create_meetings, meeting_day_of_week);
