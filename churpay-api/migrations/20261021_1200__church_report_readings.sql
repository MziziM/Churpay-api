-- CHUR AI's reading of Reports (2026-10-21): one per church, period and view (the sections the reader may open), so
-- opening it again costs nothing from the church's monthly CHUR AI allowance; "Read again" replaces it.
create table if not exists church_report_readings (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  period_from date not null,
  period_to date not null,
  scope text not null,
  reading text not null,
  created_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  unique (church_id, period_from, period_to, scope)
);
