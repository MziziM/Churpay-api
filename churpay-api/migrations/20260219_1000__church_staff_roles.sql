-- Extend members.role for Church Life staff matrix.
alter table if exists members
  drop constraint if exists members_role_valid;

alter table if exists members
  add constraint members_role_valid
  check (role in ('member', 'admin', 'accountant', 'finance', 'pastor', 'volunteer'))
  not valid;

alter table if exists members
  validate constraint members_role_valid;
