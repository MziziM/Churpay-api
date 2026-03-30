create table if not exists webhook_inbox (
  id uuid primary key default gen_random_uuid(),
  provider text not null,
  endpoint text not null,
  idempotency_key text not null,
  provider_event_id text null,
  status text not null default 'PENDING',
  attempt_count int not null default 0,
  next_attempt_at timestamptz not null default now(),
  last_attempted_at timestamptz null,
  processed_at timestamptz null,
  locked_at timestamptz null,
  event_id uuid references payment_events(id) on delete set null,
  payload_hash text not null,
  headers_json jsonb not null default '{}'::jsonb,
  query_json jsonb not null default '{}'::jsonb,
  body_json jsonb not null default '{}'::jsonb,
  raw_body text not null default '',
  normalized_event_json jsonb not null default '{}'::jsonb,
  last_error text null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

create unique index if not exists idx_webhook_inbox_provider_idempotency
  on webhook_inbox (provider, idempotency_key);

create unique index if not exists idx_webhook_inbox_provider_event
  on webhook_inbox (provider, provider_event_id)
  where provider_event_id is not null;

create index if not exists idx_webhook_inbox_status_next_attempt
  on webhook_inbox (status, next_attempt_at asc, created_at asc);

create index if not exists idx_webhook_inbox_provider_status_next_attempt
  on webhook_inbox (provider, status, next_attempt_at asc, created_at asc);
