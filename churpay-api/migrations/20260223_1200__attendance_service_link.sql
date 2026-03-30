-- Link attendance records to church services so multiple services can be tracked per date.

alter table if exists church_attendance_records
  add column if not exists service_id uuid references church_services(id) on delete set null;

-- Backfill where a single unambiguous service exists for the same church/date/campus.
with service_matches as (
  select
    a.id as attendance_id,
    min(s.id::text)::uuid as service_id,
    count(*)::int as match_count
  from church_attendance_records a
  join church_services s
    on s.church_id = a.church_id
   and s.service_date = a.service_date
   and (
     (a.campus_id is null and s.campus_id is null)
     or s.campus_id = a.campus_id
   )
  where a.service_id is null
  group by a.id
)
update church_attendance_records a
set service_id = m.service_id
from service_matches m
where a.id = m.attendance_id
  and m.match_count = 1;

alter table if exists church_attendance_records
  drop constraint if exists church_attendance_records_unique_service_date;

create unique index if not exists uq_church_attendance_records_church_service
  on church_attendance_records (church_id, service_id)
  where service_id is not null;

create index if not exists idx_church_attendance_records_church_service_date
  on church_attendance_records (church_id, service_date desc, service_id);
