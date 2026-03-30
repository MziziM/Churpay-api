-- Church Growth broadcasts: segmented in-app campaigns with delivery tracking.

create extension if not exists pgcrypto;

create table if not exists church_broadcasts (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  segment_key text not null,
  segment_tag text,
  title text not null,
  body text not null,
  data_json jsonb not null default '{}'::jsonb,
  status text not null default 'DRAFT',
  audience_count int not null default 0,
  sent_count int not null default 0,
  failed_count int not null default 0,
  created_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  sent_at timestamptz,
  constraint church_broadcasts_status_valid check (status in ('DRAFT', 'SENT', 'PARTIAL', 'FAILED'))
);

create index if not exists idx_church_broadcasts_church_created
  on church_broadcasts (church_id, created_at desc);

create index if not exists idx_church_broadcasts_church_status
  on church_broadcasts (church_id, status, created_at desc);

create table if not exists church_broadcast_recipients (
  id uuid primary key default gen_random_uuid(),
  broadcast_id uuid not null references church_broadcasts(id) on delete cascade,
  church_id uuid not null references churches(id) on delete cascade,
  member_pk uuid not null references members(id) on delete cascade,
  member_id text,
  notification_id uuid references notifications(id) on delete set null,
  status text not null default 'SENT',
  error text,
  created_at timestamptz not null default now(),
  read_at timestamptz,
  constraint church_broadcast_recipients_status_valid check (status in ('SENT', 'FAILED')),
  constraint church_broadcast_recipients_unique_member unique (broadcast_id, member_pk)
);

create index if not exists idx_church_broadcast_recipients_broadcast
  on church_broadcast_recipients (broadcast_id, status, created_at asc);

create index if not exists idx_church_broadcast_recipients_member
  on church_broadcast_recipients (member_pk, created_at desc);
