-- "We missed you" (founder 2026-11-24): one warm WhatsApp message to a member who usually comes and has missed two
-- Sundays in a row. One line per absence: planned, then sent or dropped (they came back, no consent, not approved).
create table if not exists member_missed_you (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  member_pk uuid not null references members(id) on delete cascade,
  missed_since date not null,
  due_at timestamptz not null,
  status text not null default 'PENDING' check (status in ('PENDING', 'SENT', 'SKIPPED')),
  reason text,
  sent_at timestamptz,
  created_at timestamptz not null default now(),
  unique (member_pk, missed_since)
);
create index if not exists member_missed_you_due on member_missed_you (due_at) where status = 'PENDING';
create index if not exists member_missed_you_church on member_missed_you (church_id, created_at desc);
