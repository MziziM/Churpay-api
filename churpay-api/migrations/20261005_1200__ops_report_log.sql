-- The owner's ops reports (src/ops-reports.js): one row per report and slot, so several worker processes send each
-- report once. Kept as a record of what was sent and whether it needed the owner.
create table if not exists ops_report_log (
  id uuid primary key default gen_random_uuid(),
  kind text not null,
  slot text not null,
  sent_at timestamptz,
  needs_attention boolean,
  created_at timestamptz not null default now(),
  unique (kind, slot)
);
