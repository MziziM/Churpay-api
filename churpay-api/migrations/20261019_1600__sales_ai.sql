-- AI in the CRM (founder 2026-10-19: 'build all'): the brief written for a church, the notes' say in its promising
-- score, what a church's reply means, and the month's coaching reports.
alter table sales_leads add column if not exists ai_brief text;
alter table sales_leads add column if not exists ai_brief_at timestamptz;
alter table sales_leads add column if not exists ai_warmth integer;
alter table sales_leads add column if not exists ai_warmth_reason text;
alter table sales_leads add column if not exists ai_warmth_at timestamptz;
alter table sales_activities add column if not exists ai_read jsonb;
create table if not exists sales_ai_reports (
  id uuid primary key default gen_random_uuid(),
  month text not null,
  rep_email text,
  data jsonb not null,
  created_by text,
  created_at timestamptz not null default now()
);
create unique index if not exists sales_ai_reports_month_rep on sales_ai_reports (month, (coalesce(rep_email, '')));
