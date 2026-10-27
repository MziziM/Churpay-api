-- Pass it on + Sound and camera (founder 2026-10-27: "lets build them but should not be public let them be tested by me
-- only"). Both stay hidden until the owner switches them on for a church (church_labs) from the owner portal.

-- Features under test, switched on per church by the owner only.
create table if not exists church_labs (
  church_id uuid not null references churches(id) on delete cascade,
  code text not null check (code in ('PASS_IT_ON', 'GEAR')),
  on_at timestamptz not null default now(),
  set_by text,
  primary key (church_id, code)
);

-- Pass it on: a church gives equipment it no longer uses to another church. Free; the receiving church collects.
create table if not exists church_giveaways (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  asset_id uuid references church_assets(id) on delete set null,
  title text not null,
  kind text not null default 'OTHER' check (kind in ('SOUND', 'MUSIC', 'CAMERA', 'SEATING', 'KIDS', 'KITCHEN', 'TRANSPORT', 'OTHER')),
  condition text not null check (condition in ('WORKING', 'NEEDS_FIX', 'FOR_PARTS')),
  condition_note text,
  includes text,
  area text not null,
  pickup_address text,
  contact_name text,
  contact_phone text,
  collect_by date,
  value_left numeric(14,2) not null default 0 check (value_left >= 0),
  needs_council boolean not null default false,
  council_minute text,
  status text not null default 'AWAITING_YES' check (status in ('AWAITING_YES', 'LISTED', 'CHOSEN', 'GIVEN', 'DECLINED', 'WITHDRAWN')),
  listed_by uuid references members(id) on delete set null,
  approved_by uuid references members(id) on delete set null,
  approved_at timestamptz,
  decline_reason text,
  chosen_ask_id uuid,
  given_at timestamptz,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);
create index if not exists idx_church_giveaways_church on church_giveaways (church_id, created_at desc);
create index if not exists idx_church_giveaways_listed on church_giveaways (status, created_at desc);

create table if not exists church_giveaway_photos (
  id uuid primary key default gen_random_uuid(),
  giveaway_id uuid not null references church_giveaways(id) on delete cascade,
  kind text not null default 'LISTING' check (kind in ('LISTING', 'HANDOVER')),
  mime text not null,
  data bytea not null,
  created_at timestamptz not null default now()
);
create index if not exists idx_church_giveaway_photos on church_giveaway_photos (giveaway_id, created_at);

create table if not exists church_giveaway_asks (
  id uuid primary key default gen_random_uuid(),
  giveaway_id uuid not null references church_giveaways(id) on delete cascade,
  church_id uuid not null references churches(id) on delete cascade,
  reason text not null,
  status text not null default 'OPEN' check (status in ('OPEN', 'CHOSEN', 'NOT_CHOSEN', 'WITHDRAWN', 'RECEIVED')),
  for_church_use boolean not null default true,
  asked_by uuid references members(id) on delete set null,
  received_by uuid references members(id) on delete set null,
  received_at timestamptz,
  received_asset_id uuid references church_assets(id) on delete set null,
  created_at timestamptz not null default now(),
  unique (giveaway_id, church_id)
);
create index if not exists idx_church_giveaway_asks_church on church_giveaway_asks (church_id, status);

create table if not exists church_giveaway_events (
  id bigserial primary key,
  giveaway_id uuid not null references church_giveaways(id) on delete cascade,
  church_id uuid not null references churches(id) on delete cascade,
  action text not null,
  member_pk uuid references members(id) on delete set null,
  detail jsonb not null default '{}'::jsonb,
  created_at timestamptz not null default now()
);
create index if not exists idx_church_giveaway_events on church_giveaway_events (giveaway_id, created_at);

-- Sound and camera: packs for churches that are starting. Prices are what a church pays in a shop (2026-10-27);
-- an estimate waits for the dealer's written church price.
create table if not exists gear_packs (
  id text primary key,
  step int not null,
  name text not null,
  blurb text not null,
  items jsonb not null default '[]'::jsonb,
  price numeric(14,2) not null check (price >= 0),
  price_is_estimate boolean not null default true,
  illo text,
  illo2 text,
  kind text not null default 'SOUND',
  dealer_email text,
  active boolean not null default true,
  updated_at timestamptz not null default now()
);
insert into gear_packs (id, step, name, blurb, items, price, price_is_estimate, illo, illo2, kind) values
  ('first-voice', 1, 'First voice', 'So everyone in the hall hears the preacher and the worship leader',
   '["Shure BLX24/SM58 wireless mic","Shure SM58 wired mic","Stand and cable"]'::jsonb, 11348, false, 'ob-mic', 'ob-cable', 'SOUND'),
  ('first-band', 2, 'First band', 'When a keyboard and singers join; mixed from a phone or tablet',
   '["Behringer XR18 digital mixer","Takes the First voice mics","Set up for the room by the dealer"]'::jsonb, 13000, true, 'ob-mixer', 'ob-speaker', 'SOUND'),
  ('first-stream', 3, 'First stream', 'One camera to YouTube or Facebook, with sound from the mixer',
   '["Blackmagic ATEM Mini Pro","One PTZ camera with remote","Room for a second camera later"]'::jsonb, 19000, true, 'ob-camera', 'ob-laptop', 'CAMERA')
on conflict (id) do nothing;

-- A fund the members give to for a pack.
create table if not exists church_gear_raises (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  pack_id text not null references gear_packs(id),
  fund_id uuid not null references funds(id) on delete cascade,
  target numeric(14,2) not null check (target > 0),
  target_date date,
  created_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  unique (church_id, pack_id)
);

create table if not exists church_gear_orders (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  pack_id text not null references gear_packs(id),
  ref text not null,
  price numeric(14,2) not null,
  status text not null default 'ASKED' check (status in ('ASKED', 'ORDERED', 'DELIVERED', 'DECLINED', 'CANCELLED')),
  note text,
  asked_by uuid references members(id) on delete set null,
  approved_by uuid references members(id) on delete set null,
  approved_at timestamptz,
  decline_reason text,
  delivered_by uuid references members(id) on delete set null,
  delivered_at timestamptz,
  asset_ids uuid[] not null default '{}',
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  unique (ref)
);
create index if not exists idx_church_gear_orders_church on church_gear_orders (church_id, created_at desc);
