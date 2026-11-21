-- Founder 2026-11-21: "what if a child that has parent came alone this week" -> "the fact parent allowed a child to come
-- to church they also allow him to go". A child who has a parent on record but walked in alone this week is checked in
-- as "came alone today", and the teacher may then let them go, as for a child saved as coming alone. The mark is put on
-- at check-in (came_alone); a child an adult brought is not marked, and still leaves only with a parent or an approved
-- collector. The parent is told when their child is checked in alone and when they go home.
alter table church_children_checkins add column if not exists came_alone boolean not null default false;

create or replace function enforce_child_collector_policy() returns trigger language plpgsql as $$
declare child church_household_children; approved boolean; is_parent boolean; prohibited boolean;
begin
 if old.checked_out_at is not null or new.checked_out_at is null then return new; end if;
 if exists(select 1 from church_child_pickup_overrides o where o.checkin_id=new.id and o.church_id=new.church_id and o.status='APPROVED' and o.approved_by=new.checked_out_by_member_pk) then return new; end if;
 if new.household_child_id is null then
  -- visiting child (not on Churpay): the guardian written at drop-off collects when the desk checked the matching
  -- pickup code and confirmed them (pickup_code_verified_at is set only by that path). Anyone else: supervisor review.
  if new.pickup_code_verified_at is not null and old.pickup_code_verified_at is null
     and new.parent_name is not distinct from old.parent_name and lower(trim(coalesce(new.parent_name,''))) <> ''
     and lower(regexp_replace(trim(coalesce(new.picked_up_parent_name,'')),'\s+',' ','g')) = lower(regexp_replace(trim(coalesce(new.parent_name,'')),'\s+',' ','g')) then
   return new;
  end if;
  raise exception 'Walk-in pickup needs a supervisor to review the collector identity.';
 end if;
 select * into child from church_household_children where id=new.household_child_id and church_id=new.church_id;
 -- going home on their own: a child saved as coming alone (no parent on the profile), or a child who was checked in
 -- as "came alone today" (the mark must already be on the check-in before this release: old.came_alone). A signed-in
 -- teacher lets them go and nobody is written down as the collector.
 if new.left_alone and new.picked_up_parent_member_pk is null and new.checked_out_by_member_pk is not null
    and ((child.comes_alone and child.parent_member_pk is null) or (old.came_alone and new.came_alone)) then
  return new;
 end if;
 if new.left_alone then raise exception 'Only a child who came alone may go home alone.'; end if;
 select exists(select 1 from church_child_collectors where child_id=child.id and member_pk=new.picked_up_parent_member_pk and church_id=new.church_id and status='PROHIBITED') into prohibited;
 if coalesce(prohibited,false) then raise exception 'This collector is not allowed to collect this child. Ask a supervisor for help.'; end if;
 is_parent := new.picked_up_parent_member_pk is not null and (
   child.parent_member_pk = new.picked_up_parent_member_pk
   or exists(
     select 1 from church_household_children sib
      where sib.church_id = child.church_id and sib.parent_member_pk = new.picked_up_parent_member_pk and sib.active is not false
        and ((sib.child_member_pk is not null and sib.child_member_pk = child.child_member_pk)
          or (lower(trim(coalesce(sib.child_name,''))) <> '' and lower(trim(coalesce(sib.child_name,''))) = lower(trim(coalesce(child.child_name,'')))
              and sib.date_of_birth is not distinct from child.date_of_birth))));
 if is_parent then return new; end if;
 if child.collectors_reviewed_at is null then raise exception 'Collector permissions must be reviewed by a supervisor before release.'; end if;
 select status='APPROVED' into approved from church_child_collectors where child_id=child.id and member_pk=new.picked_up_parent_member_pk and church_id=new.church_id;
 if coalesce(approved,false)=false then raise exception 'This collector is not approved for this child. Ask a supervisor for help.'; end if;
 return new;
end;
$$;
