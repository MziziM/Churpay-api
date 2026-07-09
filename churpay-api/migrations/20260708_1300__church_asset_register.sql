create extension if not exists pgcrypto;

create table if not exists church_assets (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  name text not null,
  category text,
  description text,
  location text,
  custodian_name text,
  asset_tag text,
  serial_number text,
  quantity integer not null default 1,
  unit_cost numeric(14,2) not null default 0,
  purchase_date date,
  condition text not null default 'GOOD',
  status text not null default 'ACTIVE',
  useful_life_months integer,
  salvage_value numeric(14,2) not null default 0,
  depreciation_method text not null default 'STRAIGHT_LINE',
  notes text,
  created_by uuid references members(id) on delete set null,
  updated_by uuid references members(id) on delete set null,
  retired_at timestamptz,
  retired_by uuid references members(id) on delete set null,
  retire_reason text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint church_assets_quantity_positive check (quantity > 0),
  constraint church_assets_unit_cost_nonnegative check (unit_cost >= 0),
  constraint church_assets_salvage_nonnegative check (salvage_value >= 0),
  constraint church_assets_useful_life_positive check (useful_life_months is null or useful_life_months > 0),
  constraint church_assets_condition_valid check (condition in ('NEW','GOOD','FAIR','POOR','BROKEN','UNKNOWN')),
  constraint church_assets_status_valid check (status in ('ACTIVE','MAINTENANCE','RETIRED','DISPOSED','LOST')),
  constraint church_assets_depreciation_valid check (depreciation_method in ('NONE','STRAIGHT_LINE'))
);

create index if not exists idx_church_assets_church_status
  on church_assets (church_id, status, created_at desc);

create index if not exists idx_church_assets_church_category
  on church_assets (church_id, category, name);

create unique index if not exists uq_church_assets_church_asset_tag
  on church_assets (church_id, lower(asset_tag))
  where asset_tag is not null;

create table if not exists church_asset_audit_logs (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  asset_id uuid references church_assets(id) on delete set null,
  action text not null,
  actor_id uuid references members(id) on delete set null,
  before_data jsonb,
  after_data jsonb,
  reason text,
  created_at timestamptz not null default now(),
  constraint church_asset_audit_logs_action_valid check (action in ('CREATE','UPDATE','RETIRE','RESTORE'))
);

create index if not exists idx_church_asset_audit_logs_church_created
  on church_asset_audit_logs (church_id, created_at desc);

create index if not exists idx_church_asset_audit_logs_asset_created
  on church_asset_audit_logs (asset_id, created_at desc);
