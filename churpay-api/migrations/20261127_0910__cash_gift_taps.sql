-- One cash gift per tap: a second identical request inside 15 seconds gets the first gift back (2026-11-27 break test:
-- two taps at the same instant saved two gifts).
create table if not exists cash_gift_taps (
  tap_key text primary key,
  created_at timestamptz not null default now(),
  payment_intent_id uuid
);
