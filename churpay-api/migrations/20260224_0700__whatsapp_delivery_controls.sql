create extension if not exists pgcrypto;

create table if not exists church_whatsapp_settings (
  church_id uuid primary key references churches(id) on delete cascade,
  enabled boolean not null default false,
  provider text not null default 'LOG',
  sender_name text,
  fallback_to_in_app boolean not null default true,
  created_by uuid references members(id) on delete set null,
  updated_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

do $$
begin
  if not exists (
    select 1
    from pg_constraint
    where conname = 'church_whatsapp_settings_provider_check'
      and conrelid = 'church_whatsapp_settings'::regclass
  ) then
    alter table church_whatsapp_settings
      add constraint church_whatsapp_settings_provider_check
      check (provider in ('LOG', 'HTTP'));
  end if;
end $$;

create table if not exists church_whatsapp_templates (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  template_key text not null,
  provider_template_name text not null,
  locale text not null default 'en_ZA',
  status text not null default 'PENDING',
  active boolean not null default true,
  required_fields text[] not null default '{}'::text[],
  created_by uuid references members(id) on delete set null,
  updated_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

do $$
begin
  if not exists (
    select 1
    from pg_constraint
    where conname = 'church_whatsapp_templates_status_check'
      and conrelid = 'church_whatsapp_templates'::regclass
  ) then
    alter table church_whatsapp_templates
      add constraint church_whatsapp_templates_status_check
      check (status in ('PENDING', 'APPROVED', 'REJECTED', 'DISABLED'));
  end if;
end $$;

create unique index if not exists idx_church_whatsapp_templates_unique_key
  on church_whatsapp_templates (church_id, lower(template_key), lower(locale));

create index if not exists idx_church_whatsapp_templates_lookup
  on church_whatsapp_templates (church_id, active, status, updated_at desc);

create table if not exists notification_delivery_events (
  id uuid primary key default gen_random_uuid(),
  outbox_id uuid not null references notification_outbox(id) on delete cascade,
  church_id uuid references churches(id) on delete set null,
  member_id uuid references members(id) on delete set null,
  channel text not null,
  attempt_count int not null default 0,
  event_type text not null,
  status text not null,
  provider text,
  provider_message_id text,
  error text,
  payload_json jsonb not null default '{}'::jsonb,
  created_at timestamptz not null default now()
);

do $$
begin
  if not exists (
    select 1
    from pg_constraint
    where conname = 'notification_delivery_events_channel_check'
      and conrelid = 'notification_delivery_events'::regclass
  ) then
    alter table notification_delivery_events
      add constraint notification_delivery_events_channel_check
      check (channel in ('IN_APP', 'WHATSAPP'));
  end if;

  if not exists (
    select 1
    from pg_constraint
    where conname = 'notification_delivery_events_status_check'
      and conrelid = 'notification_delivery_events'::regclass
  ) then
    alter table notification_delivery_events
      add constraint notification_delivery_events_status_check
      check (status in ('SENT', 'FAILED', 'RETRY', 'SKIPPED', 'FALLBACK'));
  end if;
end $$;

create index if not exists idx_notification_delivery_events_outbox_created
  on notification_delivery_events (outbox_id, created_at desc);

create index if not exists idx_notification_delivery_events_channel_status_created
  on notification_delivery_events (channel, status, created_at desc);

create index if not exists idx_notification_delivery_events_church_created
  on notification_delivery_events (church_id, created_at desc);
