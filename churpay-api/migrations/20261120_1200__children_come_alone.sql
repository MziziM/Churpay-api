-- Founder 2026-11-20: "some of townships kids come alone in church unlike in city". A child could only be saved under a
-- parent who is a member, and could only leave with a parent or a named guardian, so a child who walks to church alone
-- had no way in. Now a child profile may have no parent when it is marked "comes alone", and the teacher lets that child
-- go after the service (founder's choice: "Teacher lets them go"). Only the child's name is needed to save the profile.
alter table church_household_children alter column parent_member_pk drop not null;
alter table church_household_children add column if not exists comes_alone boolean not null default false;
alter table church_household_children add column if not exists home_area text;
-- a child at the desk knows their age, not always their birthday: the year is enough for the right room, and no
-- birthday is made up
alter table church_household_children add column if not exists birth_year smallint;

do $$
begin
  if not exists (select 1 from pg_constraint where conname = 'church_household_children_parent_or_alone') then
    alter table church_household_children
      add constraint church_household_children_parent_or_alone check (parent_member_pk is not null or comes_alone);
  end if;
end $$;

create index if not exists idx_church_household_children_alone
  on church_household_children (church_id, lower(child_name)) where comes_alone;

-- the teacher let the child go home on their own
alter table church_children_checkins add column if not exists left_alone boolean not null default false;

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
 -- a child who comes alone (no parent on the profile) goes home on their own: a signed-in teacher or usher lets them
 -- go, and nobody is written down as the collector. A child with a parent never takes this path.
 if child.comes_alone and child.parent_member_pk is null and new.left_alone
    and new.picked_up_parent_member_pk is null and new.checked_out_by_member_pk is not null then
  return new;
 end if;
 if new.left_alone then raise exception 'Only a child saved as coming alone may go home alone.'; end if;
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
