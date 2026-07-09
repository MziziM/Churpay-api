create extension if not exists pgcrypto;

create table if not exists support_notes (
  id uuid primary key default gen_random_uuid(),
  target_type text not null,
  target_id text not null,
  church_id uuid references churches(id) on delete set null,
  author_email text,
  body text not null,
  created_at timestamptz not null default now()
);

create index if not exists idx_support_notes_target_created
  on support_notes (target_type, target_id, created_at desc);

create index if not exists idx_support_notes_church_created
  on support_notes (church_id, created_at desc);
