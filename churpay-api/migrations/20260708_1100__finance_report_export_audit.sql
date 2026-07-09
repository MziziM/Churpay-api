create extension if not exists pgcrypto;

create table if not exists church_finance_report_export_logs (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  actor_id uuid references members(id) on delete set null,
  actor_role text,
  report_key text not null,
  export_format text not null default 'csv',
  filters jsonb not null default '{}'::jsonb,
  row_counts jsonb not null default '{}'::jsonb,
  summary jsonb not null default '{}'::jsonb,
  warnings jsonb not null default '[]'::jsonb,
  capped_sections jsonb not null default '[]'::jsonb,
  ip_address text,
  user_agent text,
  created_at timestamptz not null default now()
);

create index if not exists idx_church_finance_report_export_logs_church_created
  on church_finance_report_export_logs (church_id, created_at desc);

create index if not exists idx_church_finance_report_export_logs_report_created
  on church_finance_report_export_logs (church_id, report_key, created_at desc);

