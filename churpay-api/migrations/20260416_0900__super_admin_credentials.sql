create table if not exists super_admin_credentials (
  email text primary key,
  password_hash text not null,
  reset_token_hash text,
  reset_code_hash text,
  reset_expires_at timestamptz,
  reset_sent_at timestamptz,
  reset_used_at timestamptz,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

create index if not exists super_admin_credentials_reset_expires_idx
  on super_admin_credentials (reset_expires_at);
