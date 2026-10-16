-- Find churches in the CRM (2026-10-16): every search is counted, so the owner sees how much of Google's free 1 000
-- searches a month are used, and who searched for what.
create table if not exists sales_finder_searches (
  id uuid primary key default gen_random_uuid(),
  source text not null check (source in ('GOOGLE', 'FACEBOOK')),
  query text not null,
  results int not null default 0,
  actor_email text,
  created_at timestamptz not null default now()
);
create index if not exists sales_finder_searches_month on sales_finder_searches (created_at);
