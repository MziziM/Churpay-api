-- The sign-up form confirms the admin's email with a code BEFORE the application can be sent (founder 2026-11-20:
-- "why do we allow churches to send their application while the email is not verified"). One row per email being
-- confirmed; only hashes are kept. A confirmed row carries a proof the form sends with the application.
create table if not exists onboarding_email_checks (
  email text primary key,
  code_hash text,
  code_expires_at timestamptz,
  attempts integer not null default 0,
  sends integer not null default 0,
  window_started_at timestamptz not null default now(),
  last_sent_at timestamptz,
  proof_hash text,
  proof_expires_at timestamptz,
  confirmed_at timestamptz,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);
