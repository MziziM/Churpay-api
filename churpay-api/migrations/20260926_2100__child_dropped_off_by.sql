-- Who dropped the child off, kept apart from checked_in_by_member_pk (which is the staff member or kids-desk device
-- that did the check-in). Only this column gives a non-parent adult sight of the check-in in their own app and a
-- place in the kiosk's "who is collecting" list; releasing to them still needs the collector policy trigger.
alter table church_children_checkins add column if not exists dropped_off_by_member_pk uuid references members(id) on delete set null;

-- Member-app drop-offs by a household adult since 2026-09-26 (method PARENT, checked in by someone other than the parent).
update church_children_checkins
   set dropped_off_by_member_pk = checked_in_by_member_pk
 where dropped_off_by_member_pk is null
   and checkin_method = 'PARENT'
   and checked_in_by_member_pk is not null
   and parent_member_pk is distinct from checked_in_by_member_pk
   and checked_in_at >= '2026-09-26';

create index if not exists church_children_checkins_dropped_off_idx
  on church_children_checkins (church_id, dropped_off_by_member_pk) where dropped_off_by_member_pk is not null;
