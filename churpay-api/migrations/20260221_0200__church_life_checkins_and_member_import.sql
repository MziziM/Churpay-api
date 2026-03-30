-- Harden Church Life check-ins for concurrency/idempotency and extend member profiles for imports.

-- 1) Check-ins uniqueness should include church_id to guarantee church-scoped dedupe.
do $$
begin
  if exists (
    select 1
    from pg_constraint
    where conname = 'church_checkins_unique_member_per_service'
      and conrelid = 'church_checkins'::regclass
  ) then
    alter table church_checkins drop constraint church_checkins_unique_member_per_service;
  end if;
exception
  when undefined_table then
    null;
end $$;

-- Keep the earliest check-in per church/service/member before enforcing uniqueness.
do $$
begin
  if to_regclass('public.church_checkins') is not null then
    with ranked as (
      select
        ctid,
        row_number() over (
          partition by church_id, service_id, member_pk
          order by checked_in_at asc nulls last, ctid
        ) as rn
      from church_checkins
    )
    delete from church_checkins c
    using ranked r
    where c.ctid = r.ctid
      and r.rn > 1;
  end if;
end $$;

alter table if exists church_checkins
  add constraint church_checkins_unique_member_per_service
  unique (church_id, service_id, member_pk);

-- 2) Baptism status support for CRM member profiles (optional input, default UNKNOWN).
alter table if exists church_member_profiles
  add column if not exists baptism_status text;

update church_member_profiles
set baptism_status = 'UNKNOWN'
where coalesce(trim(baptism_status), '') = '';

alter table if exists church_member_profiles
  alter column baptism_status set default 'UNKNOWN';

alter table if exists church_member_profiles
  alter column baptism_status set not null;

alter table if exists church_member_profiles
  drop constraint if exists church_member_profiles_baptism_status_valid;

alter table if exists church_member_profiles
  add constraint church_member_profiles_baptism_status_valid
  check (baptism_status in ('YES', 'NO', 'UNKNOWN'))
  not valid;

alter table if exists church_member_profiles
  validate constraint church_member_profiles_baptism_status_valid;
