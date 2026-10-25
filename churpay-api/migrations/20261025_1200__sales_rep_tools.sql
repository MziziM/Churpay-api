-- Sales rep tools (founder 2026-10-25: 'yes build them all').
-- 1 "Sign up together": a one-time code that fills in the church's sign-up on churpay.com and ties it to the lead.
create table if not exists sales_signup_handoffs (
  id uuid primary key default gen_random_uuid(),
  token text not null unique,
  lead_id uuid not null references sales_leads(id) on delete cascade,
  rep_email text,
  fields jsonb not null default '{}'::jsonb,
  created_at timestamptz not null default now(),
  expires_at timestamptz not null default now() + interval '14 days',
  opened_at timestamptz,
  applied_at timestamptz,
  onboarding_request_id uuid,
  followed_up_at timestamptz
);
create index if not exists idx_sales_signup_handoffs_lead on sales_signup_handoffs (lead_id, created_at desc);
alter table church_onboarding_requests add column if not exists sales_signup_ref text;
-- 2 the WhatsApp reminder the day before a demo, and what the church answered
alter table sales_leads add column if not exists demo_reminder_for timestamptz;
alter table sales_leads add column if not exists demo_reminder_sent_at timestamptz;
alter table sales_leads add column if not exists demo_confirmed_at timestamptz;
alter table sales_leads add column if not exists demo_move_asked_at timestamptz;
-- 6 asked on the first call: the system they use now, and who decides
alter table sales_leads add column if not exists current_system text;
alter table sales_leads add column if not exists decision_maker text;
