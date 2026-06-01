alter table members
  drop constraint if exists members_role_valid;

alter table members
  add constraint members_role_valid
  check (
    role in (
      'member',
      'admin',
      'accountant',
      'finance',
      'pastor',
      'kids_team',
      'connect_group_leader',
      'comms',
      'volunteer',
      'usher',
      'teacher',
      'prayer_team_lead'
    )
  ) not valid;

alter table members
  validate constraint members_role_valid;
