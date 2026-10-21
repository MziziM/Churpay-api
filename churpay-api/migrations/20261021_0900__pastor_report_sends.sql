-- The Pastor's month (2026-10-21): who had last month's report, so the 1st's run and a re-run never send twice.
-- channel CHURCH marks a church as done for the month (member_pk null); EMAIL and WHATSAPP are per person.
create table if not exists pastor_report_sends (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  month text not null,
  member_pk uuid references members(id) on delete set null,
  channel text not null check (channel in ('CHURCH', 'EMAIL', 'WHATSAPP')),
  sent_at timestamptz not null default now()
);
create unique index if not exists pastor_report_sends_once
  on pastor_report_sends (church_id, month, coalesce(member_pk, '00000000-0000-0000-0000-000000000000'::uuid), channel);
