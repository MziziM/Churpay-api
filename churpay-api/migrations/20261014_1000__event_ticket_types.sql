-- Ticket types, early-bird prices, discount codes and complimentary tickets for church events (founder 2026-10-14:
-- churches were selling conference and camp tickets on Quicket; 'build 1 to 4').
--
-- An event keeps its single price for every screen that reads it; when it has ticket types, that price is the lowest
-- active one. What a buyer chose is recorded per payment in church_event_ticket_purchases, so tickets sold per type and
-- discount-code uses are counted from paid, unrefunded purchases without touching the paths that confirm a booking.

create table if not exists church_event_ticket_types (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  event_id uuid not null references church_events(id) on delete cascade,
  name text not null,
  price numeric(12, 2) not null check (price > 0),
  early_price numeric(12, 2) check (early_price is null or early_price > 0),
  early_until timestamptz,
  capacity int check (capacity is null or capacity > 0),
  sort int not null default 0,
  active boolean not null default true,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);
create index if not exists idx_event_ticket_types_event on church_event_ticket_types (event_id, sort);

create table if not exists church_event_promo_codes (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  event_id uuid not null references church_events(id) on delete cascade,
  code text not null,
  kind text not null check (kind in ('PERCENT', 'AMOUNT')),
  value numeric(12, 2) not null check (value > 0),
  max_uses int check (max_uses is null or max_uses > 0),
  valid_until timestamptz,
  ticket_type_id uuid references church_event_ticket_types(id) on delete set null,
  active boolean not null default true,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);
create unique index if not exists uq_event_promo_code on church_event_promo_codes (event_id, upper(code));

create table if not exists church_event_ticket_purchases (
  payment_intent_id uuid primary key references payment_intents(id) on delete cascade,
  church_id uuid not null references churches(id) on delete cascade,
  event_id uuid not null references church_events(id) on delete cascade,
  ticket_type_id uuid references church_event_ticket_types(id) on delete set null,
  ticket_type_name text,
  quantity int not null default 1,
  base_price numeric(12, 2) not null,
  unit_price numeric(12, 2) not null,
  early_bird boolean not null default false,
  promo_code_id uuid references church_event_promo_codes(id) on delete set null,
  promo_code text,
  discount numeric(12, 2) not null default 0,
  created_at timestamptz not null default now()
);
create index if not exists idx_event_ticket_purchases_type on church_event_ticket_purchases (ticket_type_id);
create index if not exists idx_event_ticket_purchases_promo on church_event_ticket_purchases (promo_code_id);
create index if not exists idx_event_ticket_purchases_event on church_event_ticket_purchases (event_id);
