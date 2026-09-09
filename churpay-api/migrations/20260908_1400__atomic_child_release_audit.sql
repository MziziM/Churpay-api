-- Every release path, including shared-code family updates, commits its own audit row.
create or replace function readiness_audit_child_release() returns trigger language plpgsql as $$
begin
 if old.checked_out_at is null and new.checked_out_at is not null then
  insert into church_workflow_audit(church_id,actor_id,action,entity_id,details)
  values(new.church_id,new.checked_out_by_member_pk,'CHILD_RELEASE_RECORDED',new.id,jsonb_build_object('collectorId',new.picked_up_parent_member_pk,'collectorName',new.picked_up_parent_name,'method',new.checkout_method,'releasedAt',new.checked_out_at,'roomId',new.room_id));
 end if;
 return new;
end;
$$;
create trigger readiness_child_release_audit after update of checked_out_at on church_children_checkins for each row execute function readiness_audit_child_release();
