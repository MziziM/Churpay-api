-- Reactions on comments too (founder 2026-10-19: 'add them in comments too'): the replies under a call or visit. A comment on
-- the church itself is a NOTE entry and takes the entry reactions.
create table if not exists sales_comment_reactions (
  id uuid primary key default gen_random_uuid(),
  comment_id uuid not null references sales_activity_comments(id) on delete cascade,
  email text not null,
  emoji text not null check (emoji in ('👍', '🔥', '🙏', '👏', '💪')),
  created_at timestamptz not null default now(),
  unique (comment_id, email, emoji)
);
create index if not exists sales_comment_reactions_comment on sales_comment_reactions (comment_id);
