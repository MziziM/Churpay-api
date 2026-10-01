-- Month-end summary per church and month (2026-10-01): the figures the portal sent from the finance pack and CHUR AI's
-- commentary on them, kept so opening and printing again costs no AI answer. "Write again" replaces the row.
create table if not exists church_month_summaries (
  church_id uuid not null references churches(id) on delete cascade,
  month text not null check (month ~ '^\d{4}-(0[1-9]|1[0-2])$'),
  figures jsonb not null default '{}'::jsonb,
  summary text not null default '',
  created_by uuid,
  created_at timestamptz not null default now(),
  primary key (church_id, month)
);
