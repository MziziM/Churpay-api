-- Emails that never arrived.
--
-- Resend tells us (by webhook) when an address hard-bounces or the reader marks us as spam. Until now nobody at
-- Churpay saw that: a church could miss every payout notice and we would not know. One row per provider event so a
-- webhook retry never doubles up; the owner portal lists the open ones and marks them fixed.
create table if not exists email_bounces (
  id uuid primary key default gen_random_uuid(),
  email text not null,
  event_type text not null,                             -- BOUNCED | COMPLAINED
  reason text,                                          -- what the receiving side said, as the provider gave it
  subject text,
  provider text not null default 'resend',
  provider_email_id text,
  provider_event_id text not null,                      -- svix-id: the webhook's own idempotency key
  occurred_at timestamptz not null default now(),
  resolved_at timestamptz,
  resolved_by text,
  created_at timestamptz not null default now()
);

create unique index if not exists idx_email_bounces_provider_event
  on email_bounces (provider, provider_event_id);

create index if not exists idx_email_bounces_open
  on email_bounces (lower(email), occurred_at desc)
  where resolved_at is null;
