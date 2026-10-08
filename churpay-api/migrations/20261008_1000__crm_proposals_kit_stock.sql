-- CRM release 2 (founder 2026-10-08: "build all"): proposals a church opens and accepts, and church kit stock.
create table if not exists sales_proposals (
  id uuid primary key default gen_random_uuid(),
  lead_id uuid not null references sales_leads(id) on delete cascade,
  token text not null unique,
  plan_code text not null,                 -- GROWTH_MONTHLY | GROWTH_ANNUAL | CHURCH_PLUS_MONTHLY | CHURCH_PLUS_ANNUAL | STARTER
  free_months integer not null default 0 check (free_months between 0 and 12),
  include_kit boolean not null default true,
  note text,
  created_by text not null,
  created_at timestamptz not null default now(),
  viewed_at timestamptz,
  accepted_at timestamptz,
  accepted_name text,
  accepted_role text
);
create index if not exists idx_sales_proposals_lead on sales_proposals (lead_id, created_at desc);

-- kit Churpay holds (demo kiosks, QR stands) and paid orders waiting for delivery
create table if not exists sales_kit_stock (
  item_code text primary key,
  on_hand integer not null default 0,
  low_at integer not null default 1 check (low_at >= 0),
  updated_at timestamptz not null default now()
);
create table if not exists sales_kit_movements (
  id uuid primary key default gen_random_uuid(),
  item_code text not null,
  quantity integer not null,               -- + received, − delivered or used
  kind text not null check (kind in ('RECEIVED', 'DELIVERED', 'ADJUSTED')),
  sale_id uuid references sales_hardware_sales(id) on delete set null,
  note text,
  created_by text,
  created_at timestamptz not null default now()
);
alter table sales_hardware_sales add column if not exists delivery_status text not null default 'WAITING' check (delivery_status in ('WAITING', 'ORDERED', 'DELIVERED'));
alter table sales_hardware_sales add column if not exists delivered_at timestamptz;
