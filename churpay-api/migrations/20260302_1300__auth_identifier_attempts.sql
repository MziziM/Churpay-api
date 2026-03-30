create table if not exists auth_identifier_attempts (
  identifier_key text primary key,
  failure_count integer not null default 0 check (failure_count >= 0),
  first_failure_at timestamptz not null,
  locked_until timestamptz null,
  expires_at timestamptz not null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

create index if not exists auth_identifier_attempts_expires_idx
  on auth_identifier_attempts (expires_at);

create index if not exists auth_identifier_attempts_locked_until_idx
  on auth_identifier_attempts (locked_until);
