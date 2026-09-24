-- Branches stage 4 (founder 2026-09-24): separate Churpay churches link to a network under a head office. Head
-- office sees totals per assembly (never member details) and can track a monthly levy. An assembly joins only by
-- accepting an invite, and can leave at any time.
create table if not exists church_networks (
  id uuid primary key default gen_random_uuid(),
  name text not null,
  head_church_id uuid not null references churches(id) on delete cascade,
  levy_pct numeric(5,2) not null default 0 check (levy_pct >= 0 and levy_pct <= 100),
  levy_basis text not null default 'TITHES_OFFERINGS' check (levy_basis in ('TITHES_OFFERINGS', 'ALL_GIVING')),
  created_by uuid,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);
create unique index if not exists uq_church_networks_head on church_networks (head_church_id);

create table if not exists church_network_members (
  network_id uuid not null references church_networks(id) on delete cascade,
  church_id uuid not null references churches(id) on delete cascade,
  status text not null default 'INVITED' check (status in ('INVITED', 'ACTIVE', 'DECLINED', 'LEFT', 'REMOVED')),
  invited_by uuid,
  invited_at timestamptz not null default now(),
  responded_by uuid,
  responded_at timestamptz,
  primary key (network_id, church_id)
);
create index if not exists idx_church_network_members_church on church_network_members (church_id, status);

create table if not exists church_network_levies (
  id uuid primary key default gen_random_uuid(),
  network_id uuid not null references church_networks(id) on delete cascade,
  church_id uuid not null references churches(id) on delete cascade,
  period_month date not null,
  basis_amount numeric(14,2) not null default 0,
  levy_pct numeric(5,2) not null default 0,
  levy_amount numeric(14,2) not null default 0,
  status text not null default 'DUE' check (status in ('DUE', 'PAID', 'WAIVED')),
  paid_at timestamptz,
  paid_reference text,
  marked_by uuid,
  emailed_at timestamptz,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  unique (network_id, church_id, period_month)
);
