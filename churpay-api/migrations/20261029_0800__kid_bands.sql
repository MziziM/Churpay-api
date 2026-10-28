-- Kids wristbands (founder 2026-10-28: "churches want strong wristband for kids ministry because brother printing
-- stickers kids remove them"; "build it but if the churches dont want bands they continue as before").
-- Churpay makes the codes (6 characters, the last a check character), the printer prints each on a Tyvek band and its
-- stub, the owner gives a pack of 500 to a church, and that church's kids desk scans a band onto each child at check-in.
-- A band is used once. Churches without bands (the default) keep the sticker labels exactly as before.
create table if not exists kid_band_batches (
  id text primary key,                 -- B001, B002 …
  codes integer not null,
  made_by text,
  made_at timestamptz not null default now()
);

create table if not exists kid_bands (
  code text primary key,               -- TKZ349 (shown TKZ-349)
  batch_id text not null references kid_band_batches(id),
  pack_id text not null,               -- B001-P01: 500 bands
  church_id uuid references churches(id) on delete set null,
  given_at timestamptz,
  status text not null default 'NEW' check (status in ('NEW', 'USED', 'VOID')),
  checkin_id uuid,
  used_at timestamptz
);
create index if not exists kid_bands_pack_idx on kid_bands (pack_id);
create index if not exists kid_bands_church_idx on kid_bands (church_id, status);

-- on when the owner gives the church its first pack; the owner can switch it off and the church is back on stickers
create table if not exists church_kid_band_settings (
  church_id uuid primary key references churches(id) on delete cascade,
  enabled boolean not null default false,
  updated_by text,
  updated_at timestamptz not null default now()
);

alter table church_children_checkins add column if not exists band_code text;
create unique index if not exists church_children_checkins_band_code_uq on church_children_checkins (band_code) where band_code is not null;
