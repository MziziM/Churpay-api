alter table church_children_checkins
  drop constraint if exists church_children_checkins_checkin_method_valid;

alter table church_children_checkins
  add constraint church_children_checkins_checkin_method_valid check (
    upper(coalesce(checkin_method, 'TEACHER')) in ('TEACHER', 'QR', 'USHER', 'KIOSK', 'MANUAL', 'PARENT')
  );
