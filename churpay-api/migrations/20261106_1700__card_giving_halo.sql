-- Tap on Phone through Halo Dot (founder 2026-11-06 "Build it now"): each church's Halo merchant ID, from the Halo
-- merchant portal, next to its WAPPoint merchant number. Our server starts Halo transactions for that merchant ID.
alter table church_card_giving_settings add column if not exists halo_merchant_id text;
alter table church_card_giving_settings drop constraint if exists church_card_giving_halo_merchant_format;
alter table church_card_giving_settings add constraint church_card_giving_halo_merchant_format
  check (halo_merchant_id is null or halo_merchant_id ~ '^[0-9A-Za-z-]{1,40}$');
