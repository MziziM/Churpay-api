alter table if exists members
  add column if not exists account_type text;

alter table if exists members
  add column if not exists device_mode text;

update members
set account_type = 'PERSONAL'
where account_type is null;

alter table if exists members
  add constraint members_account_type_valid
  check (account_type in ('PERSONAL', 'DEVICE')) not valid;

alter table if exists members
  validate constraint members_account_type_valid;

alter table if exists members
  add constraint members_device_mode_valid
  check (device_mode is null or device_mode in ('DOOR', 'KIDS', 'VISITOR')) not valid;

alter table if exists members
  validate constraint members_device_mode_valid;

create index if not exists idx_members_account_type on members (account_type);
create index if not exists idx_members_device_mode on members (device_mode);
