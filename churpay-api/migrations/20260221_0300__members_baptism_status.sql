-- Promote church_member_profiles.baptism_status to a PostgreSQL enum and
-- add optional baptism_date for future CRM flows.

do $$
begin
  if not exists (select 1 from pg_type where typname = 'baptism_status') then
    create type baptism_status as enum ('YES', 'NO', 'UNKNOWN');
  end if;
end $$;

alter table if exists church_member_profiles
  add column if not exists baptism_status text;

update church_member_profiles
set baptism_status = 'UNKNOWN'
where coalesce(trim(baptism_status), '') = '';

do $$
declare
  current_udt text;
begin
  if to_regclass('public.church_member_profiles') is null then
    return;
  end if;

  select c.udt_name
  into current_udt
  from information_schema.columns c
  where c.table_schema = 'public'
    and c.table_name = 'church_member_profiles'
    and c.column_name = 'baptism_status'
  limit 1;

  if current_udt is distinct from 'baptism_status' then
    alter table church_member_profiles
      drop constraint if exists church_member_profiles_baptism_status_valid;

    -- Existing default may be text; drop it before casting to enum.
    alter table church_member_profiles
      alter column baptism_status drop default;

    alter table church_member_profiles
      alter column baptism_status type baptism_status
      using (
        case upper(trim(coalesce(baptism_status::text, '')))
          when 'YES' then 'YES'::baptism_status
          when 'NO' then 'NO'::baptism_status
          else 'UNKNOWN'::baptism_status
        end
      );
  end if;
end $$;

alter table if exists church_member_profiles
  alter column baptism_status set default 'UNKNOWN'::baptism_status;

alter table if exists church_member_profiles
  alter column baptism_status set not null;

alter table if exists church_member_profiles
  add column if not exists baptism_date date null;
