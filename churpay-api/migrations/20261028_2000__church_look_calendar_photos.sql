-- The church's own look in the member app (founder 2026-10-27: "how can churches customize the member app to feel
-- like theirs ... allow churches to add visuals on calendar" → "yes build all"): a cover photo, a welcome line and
-- the church's links on member Home, and a photo or poster on any calendar activity. Pictures live in their own
-- tables so the calendar and profile queries never carry image data.
create table if not exists church_looks (
  church_id uuid primary key references churches(id) on delete cascade,
  cover_data_url text,
  cover_updated_at timestamptz,
  welcome_line text check (welcome_line is null or char_length(welcome_line) <= 140),
  links jsonb not null default '{}'::jsonb,
  updated_by uuid references members(id) on delete set null,
  updated_at timestamptz not null default now()
);

create table if not exists church_calendar_activity_photos (
  activity_id uuid primary key references church_calendar_activities(id) on delete cascade,
  church_id uuid not null references churches(id) on delete cascade,
  data_url text not null,
  updated_at timestamptz not null default now()
);
create index if not exists idx_calendar_activity_photos_church on church_calendar_activity_photos (church_id);
