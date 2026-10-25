-- The rep review's CHUR AI reading, kept per period ("2026-10" or "week:2026-10-19") and person ('' = the team), so
-- opening it again costs nothing; "Write again" replaces it (founder 2026-10-25).
create table if not exists sales_rep_reviews (
  period text not null,
  rep_email text not null default '',
  reading jsonb not null,
  numbers jsonb,
  created_by text,
  created_at timestamptz not null default now(),
  primary key (period, rep_email)
);
