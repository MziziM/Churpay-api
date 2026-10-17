-- Found churches given to a rep (founder 2026-10-17: 'found churches should be in found of sales rep when i give them
-- then they decide when they want to attend them'): when and by whom, so the rep's Found shows how long one has waited.
alter table sales_found add column if not exists given_at timestamptz;
alter table sales_found add column if not exists given_by text;
