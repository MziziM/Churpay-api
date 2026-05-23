-- Standardize the two baseline funds every church must have.
insert into funds (church_id, code, name, active)
select c.id, 'general', 'General Offering', true
from churches c
on conflict (church_id, code)
do update set
  active = true,
  name = case
    when nullif(trim(coalesce(funds.name, '')), '') is null
      or lower(trim(coalesce(funds.name, ''))) in ('general giving', 'general')
    then excluded.name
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
