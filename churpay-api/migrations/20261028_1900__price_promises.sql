-- New prices (founder 2026-10-27): Growth R749, Church+ R2 249, members pay nothing on either. Every church that
-- exists now was told the old prices, so each one is promised them: the old price until 30 April 2027, then the
-- founding price (20% off) until 30 April 2028 (src/price-promise.js writes it onto the subscription).
create table if not exists church_price_promises (
  church_id uuid primary key references churches(id) on delete cascade,
  source text not null default 'EXISTING' check (source in ('EXISTING', 'APPLIED_BEFORE', 'OWNER')),
  note text,
  applied_cents int,
  applied_until timestamptz,
  applied_stage text,
  notice_sent_at timestamptz,
  created_by text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

insert into church_price_promises (church_id, source, note)
select id, 'EXISTING', 'A church before the prices changed on 28 October 2026'
  from churches
on conflict (church_id) do nothing;
