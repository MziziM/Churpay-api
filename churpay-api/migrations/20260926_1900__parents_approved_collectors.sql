-- Founder decision 2026-09-26: a child's parents count as approved collectors unless a supervisor has marked them
-- PROHIBITED. Before this, even the parent was refused until a supervisor listed them. Everyone else is unchanged:
-- release only to a supervisor-approved collector after review, or through an approved pickup override.
-- "Parent" = the parent linked to the checked-in child row, or a parent whose own row is the same child
-- (same child member, or same name and date of birth) — two parents who each added the child.
create or replace function enforce_child_collector_policy() returns trigger language plpgsql as $$
declare child church_household_children; approved boolean; is_parent boolean; prohibited boolean;
begin
 if old.checked_out_at is not null or new.checked_out_at is null then return new; end if;
 if exists(select 1 from church_child_pickup_overrides o where o.checkin_id=new.id and o.church_id=new.church_id and o.status='APPROVED' and o.approved_by=new.checked_out_by_member_pk) then return new; end if;
 if new.household_child_id is null then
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
