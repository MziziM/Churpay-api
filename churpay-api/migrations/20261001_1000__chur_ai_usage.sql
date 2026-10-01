-- CHUR AI usage per church (founder 2026-10-01: "add tracking and cap now"). One row per answer or written text, with
-- the tokens OpenAI reports, so the real cost per question is known before AI is priced. church_id is null for
-- Churpay's own team (owner, support, sales portals): tracked, never capped.
create table if not exists chur_ai_usage (
  id uuid primary key default gen_random_uuid(),
  church_id uuid references churches(id) on delete set null,
  actor text,
  surface text not null,
  model text,
  input_tokens integer not null default 0,
  output_tokens integer not null default 0,
  total_tokens integer not null default 0,
  created_at timestamptz not null default now()
);
create index if not exists idx_chur_ai_usage_church_month on chur_ai_usage (church_id, created_at);
create index if not exists idx_chur_ai_usage_created on chur_ai_usage (created_at);
-- the owner can raise (or lower) one church's monthly questions without a plan change
alter table churches add column if not exists chur_ai_allowance_override integer;
