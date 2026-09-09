create or replace function bump_readiness_schedule_version() returns trigger language plpgsql as $$
begin
  new.version := old.version + 1;
  return new;
end;
$$;
create trigger readiness_schedule_version before update on ministry_schedules
for each row execute function bump_readiness_schedule_version();
