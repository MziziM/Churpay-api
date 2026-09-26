-- Founder decision 2026-09-26: a visiting family's child (checked in at the kids desk, parent not on Churpay) is released
-- to the guardian recorded at drop-off when they bring the matching pickup code and the desk confirms them by name and
-- phone. Before this every visitor child needed two supervisors through the portal. Members' children are unchanged.
alter table church_children_checkins add column if not exists pickup_code_verified_at timestamptz;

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
