-- Connect groups as service-linked records with separate analytics category.

create extension if not exists pgcrypto;

alter table if exists church_services
  add column if not exists service_category text;

update church_services
set service_category = 'MAIN'
where service_category is null;

alter table if exists church_services
  drop constraint if exists church_services_service_category_valid;

alter table if exists church_services
  add constraint church_services_service_category_valid
  check (service_category in ('MAIN', 'CONNECT_GROUP'))
  not valid;

alter table if exists church_services
  validate constraint church_services_service_category_valid;

alter table if exists church_services
  alter column service_category set default 'MAIN';

alter table if exists church_services
  alter column service_category set not null;

create index if not exists idx_church_services_church_category_date
  on church_services (church_id, service_category, service_date desc, created_at desc);

create index if not exists idx_church_services_category_date
  on church_services (service_category, service_date desc);

alter table if exists church_group_meetings
  add column if not exists service_id uuid;

alter table if exists church_group_meetings
  drop constraint if exists church_group_meetings_service_id_fkey;

alter table if exists church_group_meetings
  add constraint church_group_meetings_service_id_fkey
  foreign key (service_id) references church_services(id) on delete set null
  not valid;

alter table if exists church_group_meetings
  validate constraint church_group_meetings_service_id_fkey;

create unique index if not exists uq_church_group_meetings_service_id
  on church_group_meetings (service_id)
  where service_id is not null;

create index if not exists idx_church_group_meetings_church_service_id
  on church_group_meetings (church_id, service_id);

-- Backfill existing small-group meetings with linked CONNECT_GROUP services.
do $$
declare
  rec record;
  created_service_id uuid;
begin
  for rec in
    select
      gm.id as meeting_id,
      gm.church_id,
      gm.meeting_date,
      gm.starts_at,
      gm.ends_at,
      gm.location,
      gm.notes,
      gm.status,
      gm.created_by,
      gm.updated_by,
      g.name as group_name
    from church_group_meetings gm
    join church_groups g
      on g.id = gm.group_id
     and g.church_id = gm.church_id
    where gm.service_id is null
      and g.group_type = 'SMALL_GROUP'
  loop
    insert into church_services (
      church_id,
      campus_id,
      service_name,
      service_date,
      starts_at,
      ends_at,
      location,
      notes,
      published,
      service_category,
      created_by,
      updated_by
    )
    values (
      rec.church_id,
      null,
      left(concat(coalesce(nullif(btrim(rec.group_name), ''), 'Connect Group'), ' Connect Group'), 120),
      rec.meeting_date,
      rec.starts_at,
      rec.ends_at,
      rec.location,
      rec.notes,
      case when upper(coalesce(rec.status, 'SCHEDULED')) = 'CANCELLED' then false else true end,
      'CONNECT_GROUP',
      rec.created_by,
      rec.updated_by
    )
    returning id into created_service_id;

    update church_group_meetings
    set service_id = created_service_id
    where id = rec.meeting_id
      and church_id = rec.church_id;
  end loop;
end $$;

-- If links already existed, enforce category consistency.
update church_services s
set service_category = 'CONNECT_GROUP'
from church_group_meetings gm
join church_groups g
  on g.id = gm.group_id
 and g.church_id = gm.church_id
where gm.service_id = s.id
  and s.church_id = gm.church_id
  and g.group_type = 'SMALL_GROUP';
