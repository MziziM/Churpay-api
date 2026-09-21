-- Errors the platform itself noticed.
--
-- Until now an error was a line in a log file that nobody read: the owner heard about problems from churches. Each
-- distinct error (same place, same message once ids and numbers are taken out) is one row that counts how often it
-- happened and when; the owner is emailed when a new one appears and sees the open ones in the owner portal.
create table if not exists app_error_events (
  id uuid primary key default gen_random_uuid(),
  fingerprint text not null unique,
  source text not null,                          -- api | worker | admin-portal | owner-portal | ...
  tag text,                                      -- the "[area/route]" label the code logs with
  message text not null,
  stack text,
  route text,                                    -- METHOD /path for API errors, page address for portal errors
  status integer,
  occurrences integer not null default 1,
  first_seen_at timestamptz not null default now(),
  last_seen_at timestamptz not null default now(),
  last_church_id uuid,
  last_alerted_at timestamptz,
  resolved_at timestamptz,
  resolved_by text
);

create index if not exists idx_app_error_events_open
  on app_error_events (last_seen_at desc)
  where resolved_at is null;
