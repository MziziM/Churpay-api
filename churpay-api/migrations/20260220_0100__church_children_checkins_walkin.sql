-- ChurPay Growth: allow walk-in children check-ins without linked parent profile.

alter table if exists church_children_checkins
  alter column household_child_id drop not null,
  alter column parent_member_pk drop not null;

create index if not exists idx_church_children_checkins_walkin_service
  on church_children_checkins (church_id, service_id, checked_in_at desc)
  where household_child_id is null;
