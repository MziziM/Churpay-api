create table if not exists payment_reconciliation_incidents (
  id uuid primary key default gen_random_uuid(),
  intent_id uuid not null references payment_intents(id) on delete cascade,
  provider text not null,
  issue_code text not null,
  status text not null default 'OPEN',
  severity text not null default 'WARN',
  details jsonb not null default '{}'::jsonb,
  first_seen_at timestamptz not null default now(),
  last_seen_at timestamptz not null default now(),
  resolved_at timestamptz null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

do $$
begin
  if not exists (
    select 1
    from pg_constraint
    where conname = 'payment_reconciliation_incidents_status_check'
      and conrelid = 'payment_reconciliation_incidents'::regclass
  ) then
    alter table payment_reconciliation_incidents
      add constraint payment_reconciliation_incidents_status_check
      check (status in ('OPEN','RESOLVED','IGNORED'));
  end if;

  if not exists (
    select 1
    from pg_constraint
    where conname = 'payment_reconciliation_incidents_severity_check'
      and conrelid = 'payment_reconciliation_incidents'::regclass
  ) then
    alter table payment_reconciliation_incidents
      add constraint payment_reconciliation_incidents_severity_check
      check (severity in ('INFO','WARN','CRITICAL'));
  end if;
end $$;

create unique index if not exists idx_payment_reconcile_intent_issue_status
  on payment_reconciliation_incidents(intent_id, issue_code, status);

create index if not exists idx_payment_reconcile_status_last_seen
  on payment_reconciliation_incidents(status, last_seen_at desc);

create index if not exists idx_payment_reconcile_provider_status_last_seen
  on payment_reconciliation_incidents(provider, status, last_seen_at desc);
