-- WAPPoint payouts with their fees (founder 2026-11-23: "okay with the fees taken by them?" → "Yes, build it").
-- One row per company and payment date, from WAPPoint's paid-transactions/details: what the card sales came to, the
-- fee WAPPoint kept (VAT included) and what reached the church's bank. "lines" is the settlement report as sent.
create table if not exists wappoint_payouts (
  id bigserial primary key,
  ckey text not null,
  church_id uuid references churches(id) on delete set null,
  paid_on date not null,
  reference text,
  gross numeric(12,2) not null default 0,
  fee numeric(12,2) not null default 0,
  net numeric(12,2) not null default 0,
  rate numeric(6,3),
  sales integer not null default 0,
  lines jsonb not null default '[]'::jsonb,
  first_seen_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint wappoint_payouts_unique unique (ckey, paid_on)
);
create index if not exists wappoint_payouts_church_idx on wappoint_payouts (church_id, paid_on desc);

-- per sale, once paid out: the rate WAPPoint charged and what reached the church for it
alter table wappoint_transactions add column if not exists tx_rate numeric(6,3);
alter table wappoint_transactions add column if not exists net_amount numeric(12,2);
