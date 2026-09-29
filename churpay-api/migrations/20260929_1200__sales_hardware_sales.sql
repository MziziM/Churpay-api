-- Church kit (hardware) sold by the sales reps, and the rep's commission on it.
--
-- A rep adds kit to a lead (QUOTED). The church pays Churpay by EFT; the owner marks the sale PAID, and only then is
-- anything ordered from the supplier. The rep earns a share of what Churpay keeps (price minus cost, never below
-- zero), frozen when the sale is marked paid, and paid with that month's commission statement.
alter table sales_reps
  add column if not exists hardware_commission_bp integer not null default 1000;   -- 1000 = 10%

create table if not exists sales_hardware_sales (
  id uuid primary key default gen_random_uuid(),
  lead_id uuid not null references sales_leads(id) on delete cascade,
  rep_email text not null,                           -- the lead's owner when the kit was added
  item_code text not null,
  item_label text not null,
  quantity integer not null default 1 check (quantity between 1 and 50),
  price_cents integer not null check (price_cents >= 0),   -- per unit, what the church pays (no VAT: not registered)
  cost_cents integer not null check (cost_cents >= 0),     -- per unit, what Churpay pays the supplier
  commission_bp integer not null default 1000 check (commission_bp between 0 and 10000),
  status text not null default 'QUOTED' check (status in ('QUOTED', 'PAID', 'CANCELLED')),
  paid_at timestamptz,
  marked_paid_by text,
  commission_cents integer,                          -- frozen when marked paid
  commission_status text not null default 'EARNED' check (commission_status in ('EARNED', 'PAID')),
  commission_paid_at timestamptz,
  commission_paid_by text,
  note text,
  created_by text not null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

create index if not exists idx_sales_hardware_sales_lead on sales_hardware_sales (lead_id, created_at desc);
create index if not exists idx_sales_hardware_sales_rep_paid on sales_hardware_sales (lower(rep_email), paid_at) where status = 'PAID';

-- a paid month keeps the hardware commission it was paid with, next to the church commission and bonus
alter table sales_commission_statements
  add column if not exists hardware_cents integer not null default 0;
