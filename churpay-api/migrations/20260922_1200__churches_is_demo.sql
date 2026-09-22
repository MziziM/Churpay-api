-- A church kept for sales reps to practise on. It is deliberately not connected to Paystack, so without a way to
-- say "this one is meant to be like this" the portals would show it as a problem forever — and a warning you see
-- every day is a warning you stop reading, which is exactly when a real church needs you to notice it.
alter table churches add column if not exists is_demo boolean not null default false;

comment on column churches.is_demo is
  'Practice church for sales reps. Never auto-connected to Paystack; shown as Demo rather than as a fault.';
