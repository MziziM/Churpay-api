-- Nightly WAPPoint check (founder 2026-11-09 "Build it now"). Each night our server reads every card-giving church's
-- transactions and payouts from WAPPoint's reporting API (portal.wappoint.co.za/external/v1), keeps a copy here, and
-- ticks off the matching card gifts. Gifts WAPPoint does not know, and approved WAPPoint sales Churpay never recorded,
-- go to the owner's Alerts. Off until WAPPOINT_CHECK_ENABLED=1 and WAPPOINT_API_TOKEN are set on the servers.

-- the church's WAPPoint company key (CKEY, e.g. "WH2642"): the API reads one company at a time by it
alter table church_card_giving_settings add column if not exists wappoint_ckey text;
alter table church_card_giving_settings drop constraint if exists church_card_giving_ckey_format;
alter table church_card_giving_settings add constraint church_card_giving_ckey_format
  check (wappoint_ckey is null or wappoint_ckey ~ '^[0-9A-Za-z]{1,10}$');

-- WAPPoint's own record of each transaction, as its API sent it
create table if not exists wappoint_transactions (
  id bigserial primary key,
  ckey text not null,
  church_id uuid references churches(id) on delete set null,
  wappoint_id text not null,
  amount numeric(12,2),
  occurred_at timestamptz,
  approved boolean not null default false,
  status_raw text,
  card_last4 text,
  reference text,
  raw jsonb not null default '{}'::jsonb,
  payment_intent_id uuid references payment_intents(id) on delete set null,
  matched_by text,
  matched_at timestamptz,
  paid_out_on date,
  reviewed_at timestamptz,
  reviewed_by text,
  review_note text,
  first_seen_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint wappoint_transactions_unique unique (ckey, wappoint_id)
);
create index if not exists wappoint_transactions_intent_idx on wappoint_transactions (payment_intent_id) where payment_intent_id is not null;
create index if not exists wappoint_transactions_church_idx on wappoint_transactions (church_id, occurred_at desc);

-- where the last sync stopped, per company, and how the last run went
create table if not exists wappoint_sync_state (
  ckey text primary key,
  watermark text,
  started_at timestamptz not null default now(),
  last_run_at timestamptz,
  last_count integer not null default 0,
  last_error text
);

-- a card gift WAPPoint has no record of, looked at by the owner and set aside
alter table payment_intents add column if not exists wappoint_check_reviewed_at timestamptz;
