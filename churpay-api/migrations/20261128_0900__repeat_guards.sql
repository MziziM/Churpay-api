-- One save per click: the first request claims a key for a short time; an identical request inside that time gets the
-- first one's result instead of saving again (2026-11-28 test round: a double click sent a broadcast twice).
create table if not exists repeat_guards (
  guard_key text primary key,
  created_at timestamptz not null default now(),
  result_id uuid
);
create index if not exists idx_repeat_guards_created_at on repeat_guards (created_at);
