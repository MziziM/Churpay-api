create extension if not exists pgcrypto;

create table if not exists church_subscriptions (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null unique references churches(id) on delete cascade,
  plan_code text not null default 'GROWTH_MONTHLY',
  status text not null default 'SUSPENDED',
  has_access boolean not null default false,
  trial_starts_at timestamptz,
  trial_ends_at timestamptz,
  current_period_start timestamptz,
  current_period_end timestamptz,
  past_due_at timestamptz,
  grace_ends_at timestamptz,
  suspended_at timestamptz,
  canceled_at timestamptz,
  provider text not null default 'payfast',
  provider_subscription_id text,
  provider_last_payment_id text,
  last_event_at timestamptz,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint church_subscriptions_status_valid
    check (status in ('TRIALING', 'ACTIVE', 'PAST_DUE', 'GRACE', 'SUSPENDED', 'CANCELED')),
  constraint church_subscriptions_plan_valid
    check (plan_code in ('GROWTH_MONTHLY', 'GROWTH_ANNUAL'))
);

create index if not exists idx_church_subscriptions_status on church_subscriptions(status, updated_at desc);
create index if not exists idx_church_subscriptions_access on church_subscriptions(has_access, updated_at desc);
create index if not exists idx_church_subscriptions_trial_end on church_subscriptions(trial_ends_at);
create index if not exists idx_church_subscriptions_grace_end on church_subscriptions(grace_ends_at);

create table if not exists church_subscription_audit_logs (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  actor_type text not null default 'SYSTEM',
  actor_id uuid,
  action text not null,
  event_key text,
  before_json jsonb not null default '{}'::jsonb,
  after_json jsonb not null default '{}'::jsonb,
  created_at timestamptz not null default now(),
  constraint church_subscription_audit_actor_type_valid
    check (actor_type in ('SYSTEM', 'ADMIN', 'SUPER'))
);

create index if not exists idx_church_subscription_audit_logs_church_created
  on church_subscription_audit_logs(church_id, created_at desc);
create index if not exists idx_church_subscription_audit_logs_action_created
  on church_subscription_audit_logs(action, created_at desc);
create unique index if not exists idx_church_subscription_audit_logs_event_key_unique
  on church_subscription_audit_logs(event_key)
  where event_key is not null and btrim(event_key) <> '';

create table if not exists church_subscription_webhook_events (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  provider text not null default 'payfast',
  event_key text not null,
  payload_json jsonb not null default '{}'::jsonb,
  created_at timestamptz not null default now()
);

create unique index if not exists idx_church_subscription_webhook_events_unique
  on church_subscription_webhook_events(provider, event_key);
create index if not exists idx_church_subscription_webhook_events_church_created
  on church_subscription_webhook_events(church_id, created_at desc);

insert into church_subscriptions (
  church_id,
  plan_code,
  status,
  has_access,
  trial_starts_at,
  trial_ends_at,
  current_period_start,
  current_period_end,
  past_due_at,
  grace_ends_at,
  suspended_at,
  canceled_at,
  provider,
  last_event_at,
  created_at,
  updated_at
)
select
  c.id as church_id,
  case
    when upper(coalesce(c.operations_subscription_plan, '')) in ('GROWTH_ANNUAL', 'CHURPAY_GROWTH_ANNUAL_4990') then 'GROWTH_ANNUAL'
    else 'GROWTH_MONTHLY'
  end as plan_code,
  case
    when upper(coalesce(c.operations_subscription_status, '')) = 'ACTIVE' then 'ACTIVE'
    when upper(coalesce(c.operations_subscription_status, '')) = 'PENDING'
      and c.operations_subscription_started_at is not null
      and (
        c.operations_subscription_current_period_end is null
        or c.operations_subscription_current_period_end >= now()
      ) then 'TRIALING'
    when upper(coalesce(c.operations_subscription_status, '')) = 'PAST_DUE' then 'PAST_DUE'
    when upper(coalesce(c.operations_subscription_status, '')) = 'CANCELLED' then 'CANCELED'
    else 'SUSPENDED'
  end as status,
  (
    (
      upper(coalesce(c.operations_subscription_status, '')) = 'ACTIVE'
      and (
        c.operations_subscription_current_period_end is null
        or c.operations_subscription_current_period_end >= now()
      )
    )
    or
    (
      upper(coalesce(c.operations_subscription_status, '')) = 'PENDING'
      and c.operations_subscription_started_at is not null
      and (
        c.operations_subscription_current_period_end is null
        or c.operations_subscription_current_period_end >= now()
      )
    )
  ) as has_access,
  case
    when upper(coalesce(c.operations_subscription_status, '')) = 'PENDING'
      then c.operations_subscription_started_at
    else null
  end as trial_starts_at,
  case
    when upper(coalesce(c.operations_subscription_status, '')) = 'PENDING'
      then c.operations_subscription_current_period_end
    else null
  end as trial_ends_at,
  c.operations_subscription_started_at as current_period_start,
  c.operations_subscription_current_period_end as current_period_end,
  case
    when upper(coalesce(c.operations_subscription_status, '')) = 'PAST_DUE'
      then coalesce(c.operations_subscription_current_period_end, now())
    else null
  end as past_due_at,
  case
    when upper(coalesce(c.operations_subscription_status, '')) = 'PAST_DUE'
      then coalesce(c.operations_subscription_current_period_end, now()) + interval '7 day'
    else null
  end as grace_ends_at,
  case
    when upper(coalesce(c.operations_subscription_status, '')) in ('INACTIVE', 'PENDING', 'PAST_DUE')
      and c.operations_subscription_current_period_end is not null
      and c.operations_subscription_current_period_end < now()
      then now()
    else null
  end as suspended_at,
  c.operations_subscription_cancelled_at as canceled_at,
  'payfast' as provider,
  now() as last_event_at,
  now() as created_at,
  now() as updated_at
from churches c
where not exists (
  select 1
  from church_subscriptions s
  where s.church_id = c.id
);
