-- "What's new" for churches (founder 2026-10-09, batch 4b): the owner writes a short note each time something ships;
-- church admins see the latest on their portal's Home. Drafts stay private until published.
create table if not exists owner_updates (
  id uuid primary key default gen_random_uuid(),
  title text not null,
  body text not null default '',
  audience text not null default 'ALL' check (audience in ('ALL', 'PAYING', 'STARTER')),
  link text,
  published_at timestamptz,
  created_by text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);
create index if not exists owner_updates_published_idx on owner_updates (published_at desc) where published_at is not null;
