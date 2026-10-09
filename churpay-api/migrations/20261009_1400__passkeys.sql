-- Passkeys for the portals (founder 2026-10-09: "biometric on portals and passkey"): a church admin, the owner, a rep
-- or a staff member signs in with Face ID / Touch ID / Windows Hello instead of a password and a code. One row per
-- device key; the subject is a member (church admin portal) or a super credential email (owner, sales, staff portals).
create table if not exists passkeys (
  id uuid primary key default gen_random_uuid(),
  subject_kind text not null check (subject_kind in ('MEMBER', 'SUPER')),
  subject_id text not null,                      -- members.id, or lower(super_admin_credentials.email)
  credential_id text not null unique,            -- base64url, as the browser reports it
  public_key bytea not null,                     -- COSE key, verified by the server library
  counter bigint not null default 0,
  transports text[] not null default '{}',
  device_type text,                              -- singleDevice | multiDevice (synced to iCloud / Google)
  backed_up boolean not null default false,
  label text,                                    -- "Mzwakhe's iPhone" — what the person called it
  user_agent text,
  created_at timestamptz not null default now(),
  last_used_at timestamptz,
  revoked_at timestamptz
);
create index if not exists passkeys_subject_idx on passkeys (subject_kind, subject_id) where revoked_at is null;

-- One-time challenges: a registration (while signed in) or a sign-in (nobody signed in yet). Five minutes, single use.
create table if not exists passkey_challenges (
  id uuid primary key default gen_random_uuid(),
  kind text not null check (kind in ('REGISTER', 'LOGIN')),
  portal text not null check (portal in ('admin', 'super')),
  subject_kind text check (subject_kind in ('MEMBER', 'SUPER')),
  subject_id text,
  challenge text not null,
  expires_at timestamptz not null default now() + interval '5 minutes',
  used_at timestamptz,
  created_at timestamptz not null default now()
);
create index if not exists passkey_challenges_expires_idx on passkey_challenges (expires_at);
