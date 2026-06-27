alter table if exists church_subscriptions
  add column if not exists price_cents integer,
  add column if not exists currency text,
  add column if not exists note text,
  add column if not exists price_override_ends_at timestamptz,
  add column if not exists price_override_cycle_limit integer;

update church_subscriptions
set currency = coalesce(nullif(currency, ''), 'ZAR')
where currency is null or currency = '';
