-- Church Life compliance audit trail (profile edits + attendance overrides).

create extension if not exists pgcrypto;

create table if not exists church_life_audit_logs (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  actor_member_id uuid references members(id) on delete set null,
  actor_role text,
  action text not null,
  entity_type text not null,
  entity_id uuid,
  entity_ref text,
  before_json jsonb not null default '{}'::jsonb,
  after_json jsonb not null default '{}'::jsonb,
  meta_json jsonb not null default '{}'::jsonb,
  created_at timestamptz not null default now()
);

create index if not exists idx_church_life_audit_logs_church_created
  on church_life_audit_logs (church_id, created_at desc);

create index if not exists idx_church_life_audit_logs_action
  on church_life_audit_logs (church_id, action, created_at desc);

create index if not exists idx_church_life_audit_logs_entity
  on church_life_audit_logs (church_id, entity_type, entity_id, created_at desc);
