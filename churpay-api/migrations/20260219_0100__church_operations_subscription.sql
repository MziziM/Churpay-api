-- Gate church operations features behind a paid church subscription.
-- Initial plan: R499/month, managed per church.

alter table churches
  add column if not exists operations_subscription_status text not null default 'INACTIVE',
  add column if not exists operations_subscription_plan text,
  add column if not exists operations_subscription_price_cents integer not null default 49900,
  add column if not exists operations_subscription_currency text not null default 'ZAR',
  add column if not exists operations_subscription_requested_at timestamptz,
  add column if not exists operations_subscription_started_at timestamptz,
  add column if not exists operations_subscription_current_period_end timestamptz,
  add column if not exists operations_subscription_cancelled_at timestamptz,
  add column if not exists operations_subscription_note text;

update churches
set
  operations_subscription_status = case
    when upper(coalesce(operations_subscription_status, '')) in ('INACTIVE', 'PENDING', 'ACTIVE', 'PAST_DUE', 'CANCELLED')
      then upper(operations_subscription_status)
    else 'INACTIVE'
  end,
  operations_subscription_plan = nullif(trim(coalesce(operations_subscription_plan, '')), ''),
  operations_subscription_price_cents = case
    when coalesce(operations_subscription_price_cents, 0) > 0 then operations_subscription_price_cents
    else 49900
  end,
  operations_subscription_currency = case
    when trim(coalesce(operations_subscription_currency, '')) <> '' then upper(trim(operations_subscription_currency))
    else 'ZAR'
  end;

do $$
begin
  if not exists (
    select 1
    from pg_constraint
    where conname = 'churches_operations_subscription_status_check'
  ) then
    alter table churches
      add constraint churches_operations_subscription_status_check
      check (operations_subscription_status in ('INACTIVE', 'PENDING', 'ACTIVE', 'PAST_DUE', 'CANCELLED'));
  end if;
end$$;

create index if not exists idx_churches_operations_subscription_status
  on churches (operations_subscription_status);
