create table if not exists webhook_alert_incidents (
  id uuid primary key default gen_random_uuid(),
  provider text not null,
  issue_code text not null,
  scope_key text not null,
  church_id uuid null references churches(id) on delete set null,
  status text not null default 'OPEN',
  severity text not null default 'WARN',
  details jsonb not null default '{}'::jsonb,
  first_seen_at timestamptz not null default now(),
  last_seen_at timestamptz not null default now(),
  resolved_at timestamptz null,
  last_notified_at timestamptz null,
  notify_count int not null default 0,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

do $$
begin
  if not exists (
    select 1
    from pg_constraint
    where conname = 'webhook_alert_incidents_status_check'
      and conrelid = 'webhook_alert_incidents'::regclass
  ) then
    alter table webhook_alert_incidents
      add constraint webhook_alert_incidents_status_check
      check (status in ('OPEN','RESOLVED','IGNORED'));
  end if;

  if not exists (
    select 1
    from pg_constraint
    where conname = 'webhook_alert_incidents_severity_check'
      and conrelid = 'webhook_alert_incidents'::regclass
  ) then
    alter table webhook_alert_incidents
      add constraint webhook_alert_incidents_severity_check
      check (severity in ('INFO','WARN','CRITICAL'));
  end if;
end $$;

create unique index if not exists idx_webhook_alert_incidents_open_unique
  on webhook_alert_incidents(provider, issue_code, scope_key, status);

create index if not exists idx_webhook_alert_incidents_status_last_seen
  on webhook_alert_incidents(status, last_seen_at desc);

create index if not exists idx_webhook_alert_incidents_provider_status_last_seen
  on webhook_alert_incidents(provider, status, last_seen_at desc);

create index if not exists idx_webhook_alert_incidents_church_status_last_seen
  on webhook_alert_incidents(church_id, status, last_seen_at desc);
