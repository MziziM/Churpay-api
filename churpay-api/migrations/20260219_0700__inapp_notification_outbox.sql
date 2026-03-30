-- In-app notifications foundation + outbox queue (WhatsApp-ready schema, IN_APP processing only).

create extension if not exists pgcrypto;

alter table notifications
  add column if not exists church_id uuid references churches(id) on delete set null;

alter table notifications
  add column if not exists data_json jsonb;

update notifications n
set
  church_id = coalesce(n.church_id, m.church_id),
  data_json = coalesce(n.data_json, n.data)
from members m
where n.member_id = m.id;

create index if not exists idx_notifications_church_member_created
  on notifications (church_id, member_id, created_at desc);

create table if not exists notification_outbox (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  member_id uuid references members(id) on delete set null,
  to_phone text,
  channel text not null default 'IN_APP',
  template_key text,
  payload_json jsonb not null default '{}'::jsonb,
  status text not null default 'PENDING',
  provider_message_id text,
  last_error text,
  attempt_count int not null default 0,
  last_attempted_at timestamptz,
  next_attempt_at timestamptz not null default now(),
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint notification_outbox_channel_valid check (channel in ('IN_APP', 'WHATSAPP')),
  constraint notification_outbox_status_valid check (status in ('PENDING', 'SENT', 'FAILED', 'RETRY'))
);

create index if not exists idx_notification_outbox_pending
  on notification_outbox (status, channel, next_attempt_at asc, created_at asc);

create index if not exists idx_notification_outbox_member_created
  on notification_outbox (member_id, created_at desc);

create index if not exists idx_notification_outbox_church_created
  on notification_outbox (church_id, created_at desc);

create table if not exists member_message_consent (
  member_id uuid not null references members(id) on delete cascade,
  church_id uuid not null references churches(id) on delete cascade,
  whatsapp_opt_in boolean not null default false,
  consent_at timestamptz,
  consent_source text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  primary key (member_id, church_id)
);

create index if not exists idx_member_message_consent_church_optin
  on member_message_consent (church_id, whatsapp_opt_in, updated_at desc);
