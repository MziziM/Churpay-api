-- Add simple authority roles for volunteer teams.
-- Position/function still comes from church_ministry_roles.role_name.

alter table if exists volunteer_role_terms
  add column if not exists role_type text not null default 'MEMBER';

update volunteer_role_terms
set role_type = 'MEMBER'
where role_type is null
   or upper(trim(role_type)) not in ('LEADER', 'DEPUTY', 'MEMBER');

alter table if exists volunteer_role_terms
  alter column role_type set default 'MEMBER';

alter table if exists volunteer_role_terms
  alter column role_type set not null;

do $$
begin
  if to_regclass('public.volunteer_role_terms') is not null
     and not exists (
       select 1
       from pg_constraint
       where conname = 'volunteer_role_terms_role_type_valid'
     ) then
    alter table volunteer_role_terms
      add constraint volunteer_role_terms_role_type_valid
      check (role_type in ('LEADER', 'DEPUTY', 'MEMBER')) not valid;
  end if;
end $$;

alter table if exists volunteer_role_terms
  validate constraint volunteer_role_terms_role_type_valid;

create unique index if not exists uq_volunteer_terms_ministry_leader
  on volunteer_role_terms (church_id, ministry_id)
  where status in ('ACTIVE', 'REVIEW_DUE')
    and role_type = 'LEADER';

create unique index if not exists uq_volunteer_terms_ministry_deputy
  on volunteer_role_terms (church_id, ministry_id)
  where status in ('ACTIVE', 'REVIEW_DUE')
    and role_type = 'DEPUTY';
