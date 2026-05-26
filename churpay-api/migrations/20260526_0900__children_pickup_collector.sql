-- Track which linked parent/guardian presented the pickup QR.

do $$
begin
  if to_regclass('public.church_children_checkins') is not null then
    alter table church_children_checkins
      add column if not exists picked_up_parent_member_pk uuid references members(id) on delete set null;

    alter table church_children_checkins
      add column if not exists picked_up_parent_name text;
  end if;
end
$$;

create index if not exists idx_church_children_checkins_pickup_parent
  on church_children_checkins (church_id, picked_up_parent_member_pk, checked_out_at desc)
  where picked_up_parent_member_pk is not null;
