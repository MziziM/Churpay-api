-- Persist a reusable default location for connect-group meetings.

alter table if exists church_groups
  add column if not exists default_location text;

-- Backfill from the most recent meeting location per group when available.
update church_groups g
set default_location = latest.location
from (
  select
    gm.church_id,
    gm.group_id,
    nullif(btrim(gm.location), '') as location,
    row_number() over (
      partition by gm.church_id, gm.group_id
      order by gm.meeting_date desc, gm.updated_at desc, gm.created_at desc
    ) as rn
  from church_group_meetings gm
  where nullif(btrim(gm.location), '') is not null
) latest
where latest.rn = 1
  and latest.church_id = g.church_id
  and latest.group_id = g.id
  and nullif(btrim(coalesce(g.default_location, '')), '') is null;
