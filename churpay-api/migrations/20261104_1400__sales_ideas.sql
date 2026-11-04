-- Pastors' ideas for Churpay, logged by the reps (founder 2026-11-04: "sometimes pastors have suggestions or how we can
-- improve the platform … i want them to be able to select where they want the improvement on the form").
-- One row per idea: where in Churpay, what they suggested, who said it and how much it matters to them. The church's
-- name is kept on the row so the idea stays when a lead is deleted; the owner moves it New → Planned → Done (or Not now).
create table if not exists sales_ideas (
  id uuid primary key default gen_random_uuid(),
  lead_id uuid references sales_leads(id) on delete set null,
  activity_id uuid references sales_activities(id) on delete set null,
  church_name text not null default '',
  area text not null,
  idea text not null,
  said_by text,
  weight text not null default 'NICE',      -- NICE | HELPS | MUST (must have before they join)
  status text not null default 'NEW',       -- NEW | PLANNED | DONE | NOT_NOW
  rep_email text not null,
  status_by text,
  status_at timestamptz,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

create index if not exists idx_sales_ideas_created on sales_ideas (created_at desc);
create index if not exists idx_sales_ideas_lead on sales_ideas (lead_id);
