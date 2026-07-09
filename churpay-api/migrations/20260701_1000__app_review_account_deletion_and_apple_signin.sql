-- App Store review remediation: Sign in with Apple identity binding and
-- in-app account deletion status.

alter table if exists members
  add column if not exists apple_user_id text,
  add column if not exists deleted_at timestamptz;

create unique index if not exists idx_members_apple_user_id_unique
  on members (apple_user_id)
  where apple_user_id is not null and apple_user_id <> '' and deleted_at is null;

create index if not exists idx_members_deleted_at
  on members (deleted_at)
  where deleted_at is not null;
