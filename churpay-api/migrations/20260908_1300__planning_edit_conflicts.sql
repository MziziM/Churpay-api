-- Conflict checks must see commits made while waiting for a volunteer lock.
alter function readiness_assignment_conflicts(uuid,uuid,uuid) volatile;
create or replace function readiness_validate_schedule_edits() returns trigger language plpgsql as $$
declare conflict text;
begin
 if TG_TABLE_NAME='ministry_schedules' then
  perform m.id from members m join ministry_schedule_assignments a on a.member_pk=m.id where a.schedule_id=new.id order by m.id for update of m;
  if new.status<>'CLOSED' then
   select c.detail into conflict from ministry_schedule_assignments a cross join lateral readiness_assignment_conflicts(a.church_id,a.member_pk,a.schedule_id)c where a.schedule_id=new.id and a.status in ('ASSIGNED','CONFIRMED') limit 1;
  end if;
 else
  perform m.id from members m join ministry_schedule_assignments a on a.member_pk=m.id join ministry_schedules s on s.id=a.schedule_id where s.service_id=new.id order by m.id for update of m;
  select c.detail into conflict from ministry_schedule_assignments a join ministry_schedules s on s.id=a.schedule_id cross join lateral readiness_assignment_conflicts(a.church_id,a.member_pk,a.schedule_id)c where s.service_id=new.id and s.status<>'CLOSED' and a.status in ('ASSIGNED','CONFIRMED') limit 1;
 end if;
 if conflict is not null then raise exception 'Schedule change conflicts with volunteer availability or another assignment: %',conflict using errcode='P0001'; end if;
 return new;
end;
$$;
create trigger readiness_schedule_edit_guard after update of schedule_date,service_id,status on ministry_schedules for each row execute function readiness_validate_schedule_edits();
create trigger readiness_service_edit_guard after update of starts_at,ends_at,service_date on church_services for each row execute function readiness_validate_schedule_edits();
