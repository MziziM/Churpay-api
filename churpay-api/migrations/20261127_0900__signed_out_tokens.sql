-- Signing out ends that sign-in on the server too (2026-11-27 break test: the key kept working after Sign out).
-- Only a fingerprint of the key is kept, until the key could no longer be used or renewed.
create table if not exists signed_out_tokens (
  token_hash text primary key,
  signed_out_at timestamptz not null default now(),
  expires_at timestamptz not null
);
create index if not exists signed_out_tokens_expires_idx on signed_out_tokens (expires_at);
