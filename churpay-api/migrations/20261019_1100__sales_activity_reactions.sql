-- Reactions in the CRM (founder 2026-10-19: 'lets add reactions in crm'): 👍 🔥 🙏 👏 💪 on a rep's call, WhatsApp, visit
-- or demo, on the church's timeline and in Team activity. One of each per person per entry; tapping again takes it off.
create table if not exists sales_activity_reactions (
  id uuid primary key default gen_random_uuid(),
  activity_id uuid not null references sales_activities(id) on delete cascade,
  email text not null,
  emoji text not null check (emoji in ('👍', '🔥', '🙏', '👏', '💪')),
  created_at timestamptz not null default now(),
  unique (activity_id, email, emoji)
);
create index if not exists sales_activity_reactions_activity on sales_activity_reactions (activity_id);
