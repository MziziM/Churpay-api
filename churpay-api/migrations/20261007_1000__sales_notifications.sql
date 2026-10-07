-- CRM notifications (founder 2026-10-07: "add notifications on crm for reps and owner"): what someone should look at,
-- shown under the Notifications button with an unread count. Comments (owner -> rep, rep -> owner) and leads
-- assigned to a rep. Read when opened.
create table if not exists sales_notifications (
  id uuid primary key default gen_random_uuid(),
  recipient_email text not null,
  kind text not null,
  lead_id uuid references sales_leads(id) on delete cascade,
  activity_id uuid references sales_activities(id) on delete cascade,
  title text not null,
  body text,
  actor_email text,
  created_at timestamptz not null default now(),
  read_at timestamptz
);
create index if not exists idx_sales_notifications_recipient on sales_notifications (lower(recipient_email), created_at desc);
