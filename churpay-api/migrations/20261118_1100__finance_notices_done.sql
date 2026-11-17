-- Finance › Overview "Needs a look" (founder 2026-11-17, 'build but add ai on my finance'): a notice the owner marked
-- as fine stays away. The key names the payee, the kind of notice and its month (or day), so next month's is new.
create table if not exists finance_notices_done (
  key text primary key,
  done_by text,
  done_at timestamptz not null default now()
);
