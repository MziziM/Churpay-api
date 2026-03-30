-- Phase 2.2: reusable broadcast assets (saved audiences + templates)

create extension if not exists pgcrypto;

create table if not exists church_broadcast_saved_audiences (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  name text not null,
  segment_key text not null,
  segment_tag text,
  description text,
  active boolean not null default true,
  created_by uuid references members(id) on delete set null,
  updated_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

create unique index if not exists idx_church_broadcast_saved_audiences_unique_name
  on church_broadcast_saved_audiences (church_id, lower(name));

create index if not exists idx_church_broadcast_saved_audiences_church_active
  on church_broadcast_saved_audiences (church_id, active, created_at desc);

create table if not exists church_broadcast_templates (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  name text not null,
  title text not null,
  body text not null,
  default_segment_key text not null default 'ALL_MEMBERS',
  default_segment_tag text,
  data_json jsonb not null default '{}'::jsonb,
  active boolean not null default true,
  created_by uuid references members(id) on delete set null,
  updated_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

create unique index if not exists idx_church_broadcast_templates_unique_name
  on church_broadcast_templates (church_id, lower(name));

create index if not exists idx_church_broadcast_templates_church_active
  on church_broadcast_templates (church_id, active, created_at desc);
