-- Phase 5 foundation: event registrations + optional ticket fields.
-- Backward compatible: additive columns/table only.

create extension if not exists pgcrypto;

alter table if exists church_events
  add column if not exists capacity int;

alter table if exists church_events
  add column if not exists is_ticketed boolean not null default false;

alter table if exists church_events
  add column if not exists price numeric(12, 2);

alter table if exists church_events
  drop constraint if exists church_events_capacity_valid;

alter table if exists church_events
  add constraint church_events_capacity_valid check (capacity is null or capacity > 0);

alter table if exists church_events
  drop constraint if exists church_events_price_valid;

alter table if exists church_events
  add constraint church_events_price_valid check (price is null or price >= 0);

alter table if exists church_events
  drop constraint if exists church_events_ticketed_price_valid;

alter table if exists church_events
  add constraint church_events_ticketed_price_valid check (
    is_ticketed = false
    or price is not null
  );

create table if not exists church_event_registrations (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  event_id uuid not null references church_events(id) on delete cascade,
  member_pk uuid not null references members(id) on delete cascade,
  member_id text,
  status text not null default 'REGISTERED',
  checked_in_at timestamptz,
  canceled_at timestamptz,
  created_by uuid references members(id) on delete set null,
  updated_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint church_event_registrations_status_valid check (status in ('REGISTERED', 'CHECKED_IN', 'CANCELLED'))
);

create unique index if not exists uq_church_event_registrations_event_member
  on church_event_registrations (event_id, member_pk);

create index if not exists idx_church_event_registrations_church_event_status
  on church_event_registrations (church_id, event_id, status, created_at desc);

create index if not exists idx_church_event_registrations_church_member_status
  on church_event_registrations (church_id, member_pk, status, created_at desc);

