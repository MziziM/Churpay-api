-- Project Shop: fundraising merchandise sold through projects.
-- Sales count toward the project target but are never donations (no 18A).

create table if not exists project_items (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id),
  project_id uuid not null references church_projects(id),
  name text not null,
  description text,
  photo_url text,
  price numeric(12,2) not null check (price > 0),
  unit_cost numeric(12,2),
  fee_bearer text not null default 'BAKED',
  variants jsonb not null default '[]'::jsonb,
  fulfilment jsonb not null default '["COLLECT"]'::jsonb,
  collect_note text,
  impact_note text,
  status text not null default 'ACTIVE',
  sort_order int not null default 0,
  created_by uuid,
  updated_by uuid,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

create index if not exists project_items_church_project_idx
  on project_items (church_id, project_id, status);

create table if not exists project_orders (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id),
  project_id uuid not null,
  item_id uuid not null references project_items(id),
  order_ref text not null,
  payment_intent_id uuid,
  buyer_name text not null,
  buyer_phone text,
  buyer_email text,
  member_id uuid,
  variant_key text,
  quantity int not null default 1 check (quantity between 1 and 20),
  unit_price numeric(12,2) not null,
  items_total numeric(12,2) not null,
  delivery_method text not null default 'COLLECT',
  delivery_fee numeric(12,2) not null default 0,
  delivery_destination text,
  total_due numeric(12,2) not null,
  status text not null default 'PENDING_PAYMENT',
  tracking_code text,
  ready_at timestamptz,
  shipped_at timestamptz,
  fulfilled_at timestamptz,
  fulfilled_by uuid,
  refund_reason text,
  notify_log jsonb not null default '[]'::jsonb,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  unique (church_id, order_ref)
);

create index if not exists project_orders_church_status_idx
  on project_orders (church_id, project_id, status);
create index if not exists project_orders_member_idx
  on project_orders (member_id) where member_id is not null;
create index if not exists project_orders_intent_idx
  on project_orders (payment_intent_id) where payment_intent_id is not null;
