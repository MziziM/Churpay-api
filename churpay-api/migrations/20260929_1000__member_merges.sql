-- Founder 2026-09-29 ("lesedi accounts are duplicates"): the office can merge two records of the same person. Everything
-- pointing at the duplicate moves onto the person kept; the duplicate is closed, and what it held is kept here.
create table if not exists member_merges (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  kept_member_pk uuid not null references members(id) on delete cascade,
  merged_member_pk uuid not null,
  merged_by uuid references members(id) on delete set null,
  merged_snapshot jsonb not null default '{}'::jsonb,
  moved jsonb not null default '{}'::jsonb,
  created_at timestamptz not null default now()
);
create index if not exists idx_member_merges_church on member_merges (church_id, created_at desc);

-- "Not the same person": a group the office looked at and kept apart stops being suggested.
create table if not exists member_duplicate_dismissals (
  church_id uuid not null references churches(id) on delete cascade,
  group_key text not null,
  dismissed_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  primary key (church_id, group_key)
);
