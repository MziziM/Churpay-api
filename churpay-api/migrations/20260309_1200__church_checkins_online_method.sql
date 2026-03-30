alter table if exists church_checkins
  drop constraint if exists church_checkins_method_valid;

alter table if exists church_checkins
  add constraint church_checkins_method_valid
  check (method in ('TAP', 'QR', 'USHER', 'ONLINE'));
