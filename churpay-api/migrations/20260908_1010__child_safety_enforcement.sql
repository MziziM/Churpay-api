create table if not exists church_child_pickup_overrides(
 id uuid primary key default gen_random_uuid(),church_id uuid not null references churches(id) on delete cascade,
 checkin_id uuid not null references church_children_checkins(id) on delete cascade,
 requested_by uuid not null references members(id),reason text not null,collector_name text not null,identity_evidence text not null,
 status text not null default 'PENDING' check(status in ('PENDING','APPROVED','REJECTED')),
 approved_by uuid references members(id),created_at timestamptz not null default now(),resolved_at timestamptz
);
create or replace function enforce_child_room_capacity() returns trigger language plpgsql as $$
declare cap integer; room_church uuid;
begin
 if new.checked_out_at is not null then return new; end if;
 if new.room_id is null and new.household_child_id is not null then
  select room_id into new.room_id from church_household_children where id=new.household_child_id and church_id=new.church_id;
 end if;
 if new.room_id is not null then
  select capacity,church_id into cap,room_church from church_resources where id=new.room_id and active=true and kind='ROOM' for update;
  if not found or room_church<>new.church_id then raise exception 'Choose an active room in this church'; end if;
  if cap is not null and (select count(*) from church_children_checkins where room_id=new.room_id and checked_out_at is null and id<>new.id)>=cap then
   raise exception 'This room is full. Choose another room before checking in.';
  end if;
 end if;
 return new;
end;
$$;
drop trigger if exists child_room_capacity_guard on church_children_checkins;
create trigger child_room_capacity_guard before insert or update of room_id on church_children_checkins for each row execute function enforce_child_room_capacity();
create or replace function enforce_child_collector_policy() returns trigger language plpgsql as $$
declare child church_household_children; approved boolean;
begin
 if old.checked_out_at is not null or new.checked_out_at is null then return new; end if;
 if exists(select 1 from church_child_pickup_overrides o where o.checkin_id=new.id and o.church_id=new.church_id and o.status='APPROVED' and o.approved_by=new.checked_out_by_member_pk) then return new; end if;
 if new.household_child_id is null then
  raise exception 'Walk-in pickup needs a supervisor to review the collector identity.';
 end if;
 select * into child from church_household_children where id=new.household_child_id and church_id=new.church_id;
 if child.collectors_reviewed_at is null then raise exception 'Collector permissions must be reviewed by a supervisor before release.'; end if;
 select status='APPROVED' into approved from church_child_collectors where child_id=child.id and member_pk=new.picked_up_parent_member_pk and church_id=new.church_id;
 if coalesce(approved,false)=false then raise exception 'This collector is not approved for this child. Ask a supervisor for help.'; end if;
 return new;
end;
$$;
drop trigger if exists child_collector_policy_guard on church_children_checkins;
create trigger child_collector_policy_guard before update of checked_out_at on church_children_checkins for each row execute function enforce_child_collector_policy();
