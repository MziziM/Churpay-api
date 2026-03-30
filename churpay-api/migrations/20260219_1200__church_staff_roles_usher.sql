-- Add usher staff role for Church Life check-in and visitor follow-up workflows.
alter table if exists members
  drop constraint if exists members_role_valid;

alter table if exists members
  add constraint members_role_valid
  check (role in ('member', 'admin', 'accountant', 'finance', 'pastor', 'volunteer', 'usher'))
  not valid;

alter table if exists members
  validate constraint members_role_valid;
