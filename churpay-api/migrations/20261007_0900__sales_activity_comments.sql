-- CRM (founder 2026-10-07: "on timeline can I be allowed to add comments"): comments under a timeline entry, so the
-- owner can coach a rep on a call or visit and the rep can answer, on the lead itself.
create table if not exists sales_activity_comments (
  id uuid primary key default gen_random_uuid(),
  activity_id uuid not null references sales_activities(id) on delete cascade,
  author_email text not null,
  body text not null,
  created_at timestamptz not null default now()
);
create index if not exists idx_sales_activity_comments_activity on sales_activity_comments (activity_id, created_at);
