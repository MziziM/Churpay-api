alter table if exists members
  add column if not exists username text;

create unique index if not exists idx_members_username_unique
  on members (lower(username))
  where username is not null;

alter table if exists members
  add constraint members_device_username_valid
  check (
    username is null
    or (
      coalesce(account_type, '') = 'DEVICE'
      and username = lower(username)
      and username ~ '^[a-z][a-z0-9._-]{2,31}$'
    )
  ) not valid;

alter table if exists members
  validate constraint members_device_username_valid;
