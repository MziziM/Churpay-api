create table if not exists church_growth_auto_campaign_runs (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  campaign_key text not null,
  run_date date not null default current_date,
  status text not null default 'SKIPPED',
  audience_count int not null default 0,
  sent_count int not null default 0,
  failed_count int not null default 0,
  min_audience_count int not null default 0,
  broadcast_id uuid null references church_broadcasts(id) on delete set null,
  details jsonb not null default '{}'::jsonb,
  error text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

do $$
begin
  if not exists (
    select 1
    from pg_constraint
    where conname = 'church_growth_auto_campaign_runs_status_check'
      and conrelid = 'church_growth_auto_campaign_runs'::regclass
  ) then
    alter table church_growth_auto_campaign_runs
      add constraint church_growth_auto_campaign_runs_status_check
      check (status in ('SKIPPED', 'SENT', 'FAILED'));
  end if;
end $$;

create unique index if not exists idx_church_growth_auto_campaign_runs_unique
  on church_growth_auto_campaign_runs(church_id, campaign_key, run_date);

create index if not exists idx_church_growth_auto_campaign_runs_run_date
  on church_growth_auto_campaign_runs(run_date desc, church_id);

create index if not exists idx_church_growth_auto_campaign_runs_status
  on church_growth_auto_campaign_runs(status, run_date desc);
