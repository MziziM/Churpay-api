-- Founder 2026-09-27: churches choose the picture for their funds, serving teams, events, calendar activities and
-- services from the illustration set. null = Auto (the picture follows the name, as before).
alter table funds add column if not exists illo text;
alter table church_ministries add column if not exists illo text;
alter table church_events add column if not exists illo text;
alter table church_calendar_activities add column if not exists illo text;
alter table church_services add column if not exists illo text;
do $$
declare t text;
begin
  foreach t in array array['funds','church_ministries','church_events','church_calendar_activities','church_services'] loop
    if not exists (select 1 from pg_constraint where conname = t || '_illo_valid') then
      execute format('alter table %I add constraint %I check (illo is null or illo ~ ''^(ob|il)-[a-z-]{2,30}$'')', t, t || '_illo_valid');
    end if;
  end loop;
end $$;
