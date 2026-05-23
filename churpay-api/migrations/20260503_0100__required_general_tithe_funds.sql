-- Ensure every church has the two baseline giving funds used across app, web, QR, and cash recording.
insert into funds (church_id, code, name, active)
select c.id, 'general', 'General giving', true
from churches c
on conflict (church_id, code)
do update set
  active = true,
  name = case
    when nullif(trim(coalesce(funds.name, '')), '') is null then excluded.name
    else funds.name
  end;

insert into funds (church_id, code, name, active)
select c.id, 'tithe', 'Tithe', true
from churches c
on conflict (church_id, code)
do update set
  active = true,
  name = case
    when nullif(trim(coalesce(funds.name, '')), '') is null then excluded.name
    else funds.name
  end;
