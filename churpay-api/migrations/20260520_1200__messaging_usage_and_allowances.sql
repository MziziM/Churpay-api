create extension if not exists pgcrypto;

create table if not exists church_message_usage (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  period_month date not null,
  whatsapp_utility_count int not null default 0,
  whatsapp_marketing_count int not null default 0,
  sms_count int not null default 0,
  in_app_count int not null default 0,
  total_billable_units int not null default 0,
  allowance_units int not null default 0,
  overage_units int not null default 0,
  overage_amount_zar numeric(12,2) not null default 0,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  unique (church_id, period_month)
);

create index if not exists idx_church_message_usage_church_month
  on church_message_usage (church_id, period_month desc);

create table if not exists church_message_log (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  broadcast_id uuid references church_broadcasts(id) on delete set null,
  member_pk uuid references members(id) on delete set null,
  channel text not null check (channel in ('WHATSAPP','SMS','IN_APP')),
  template_key text,
  conversation_type text check (conversation_type is null or conversation_type in ('UTILITY','MARKETING','AUTH','SERVICE')),
  to_phone text,
  status text not null check (status in ('QUEUED','SENT','DELIVERED','FAILED','OPTED_OUT')),
  provider_message_id text,
  provider_error text,
  billable_units int not null default 1,
  cost_zar numeric(10,4),
  sent_at timestamptz default now()
);

create index if not exists idx_church_message_log_church_sent
  on church_message_log (church_id, sent_at desc);

create index if not exists idx_church_message_log_broadcast
  on church_message_log (broadcast_id);

create index if not exists idx_church_message_log_member_sent
  on church_message_log (member_pk, sent_at desc);

create table if not exists church_message_threshold_alerts (
  church_id uuid not null references churches(id) on delete cascade,
  period_month date not null,
  threshold_pct int not null,
  alerted_at timestamptz not null default now(),
  primary key (church_id, period_month, threshold_pct)
);

do $$
begin
  if not exists (
    select 1 from information_schema.columns
    where table_name = 'churches' and column_name = 'messaging_tier'
  ) then
    alter table churches add column messaging_tier text not null default 'STARTER';
  end if;

  if not exists (
    select 1 from information_schema.table_constraints
    where table_name = 'churches' and constraint_name = 'churches_messaging_tier_check'
  ) then
    alter table churches
      add constraint churches_messaging_tier_check
      check (messaging_tier in ('STARTER','GROWTH','CHURCH_PLUS','ENTERPRISE'));
  end if;

  if not exists (
    select 1 from information_schema.columns
    where table_name = 'churches' and column_name = 'messaging_allowance_override'
  ) then
    alter table churches add column messaging_allowance_override int;
  end if;

  if not exists (
    select 1 from information_schema.columns
    where table_name = 'church_broadcasts' and column_name = 'idempotency_key'
  ) then
    alter table church_broadcasts add column idempotency_key text;
  end if;

  if exists (
    select 1 from information_schema.tables
    where table_name = 'church_member_profiles'
  ) and not exists (
    select 1 from information_schema.columns
    where table_name = 'church_member_profiles' and column_name = 'whatsapp_consent'
  ) then
    alter table church_member_profiles add column whatsapp_consent boolean not null default false;
  end if;
end $$;

create index if not exists idx_church_broadcasts_idempotency_recent
  on church_broadcasts (church_id, idempotency_key, created_at desc)
  where idempotency_key is not null;
