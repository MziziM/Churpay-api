-- Kept promises (founder 2026-11-16: "how can we make sure sales reps don't miss appointments and follow-up messages
-- they promised"): every step a rep sets with a date after talking to a church, and every booked demo or visit, is one
-- row. The reminders job nudges the rep before it is due, again when it slips, tells the owner at 17:00, and the row is
-- closed as KEPT (done on its day), LATE (done after), MOVED (re-planned without contact) or DROPPED (lead closed).
create table if not exists sales_promises (
  id uuid primary key default gen_random_uuid(),
  lead_id uuid not null references sales_leads(id) on delete cascade,
  owner_email text not null,
  step text not null,
  kind text not null,
  source text not null default 'REP',
  due_at timestamptz not null,
  made_by text,
  made_at timestamptz not null default now(),
  status text not null default 'OPEN',
  closed_at timestamptz,
  done_at timestamptz,
  reminders jsonb not null default '{}'::jsonb,
  constraint sales_promises_status_check check (status in ('OPEN','KEPT','LATE','MOVED','DROPPED')),
  constraint sales_promises_source_check check (source in ('REP','APPOINTMENT'))
);
create index if not exists sales_promises_open_idx on sales_promises (due_at) where status = 'OPEN';
create index if not exists sales_promises_owner_due_idx on sales_promises (lower(owner_email), due_at);
create unique index if not exists sales_promises_lead_due_open_idx on sales_promises (lead_id, due_at) where status = 'OPEN';
