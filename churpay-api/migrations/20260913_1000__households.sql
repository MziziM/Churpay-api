-- Households (2026-09-13): a real household record instead of two free-text fields on the profile.
-- Members join by confirmation; the address engine suggests, admins and members confirm.

create table if not exists church_households (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null,
  name text not null,
  address_line1 text,
  address_line2 text,
  suburb text,
  city text,
  province text,
  postal_code text,
  address_key text,
  head_member_pk uuid,
  source text not null default 'ADMIN',      -- AUTO | MEMBER | ADMIN | IMPORT
  status text not null default 'CONFIRMED',  -- SUGGESTED | CONFIRMED
  confirmed_at timestamptz,
  confirmed_by uuid,
  created_by uuid,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);
create index if not exists idx_church_households_church on church_households (church_id, updated_at desc);
create index if not exists idx_church_households_address on church_households (church_id, address_key);

create table if not exists church_household_members (
  id uuid primary key default gen_random_uuid(),
  household_id uuid not null references church_households(id) on delete cascade,
  church_id uuid not null,
  member_pk uuid not null,
  role text not null default 'MEMBER',       -- HEAD | SPOUSE | CHILD | PARENT | RELATIVE | LODGER | MEMBER
  status text not null default 'CONFIRMED',  -- SUGGESTED | CONFIRMED
  suggested_reason text,                     -- address | surname | kids | invited | import
  added_by uuid,
  confirmed_at timestamptz,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  unique (household_id, member_pk)
);
create index if not exists idx_church_household_members_member on church_household_members (church_id, member_pk);
create index if not exists idx_church_household_members_household on church_household_members (household_id, status);

-- Backfill: every non-empty household name on a profile becomes a confirmed household (source IMPORT).
insert into church_households (church_id, name, address_line1, address_line2, suburb, city, province, postal_code, head_member_pk, source, status, confirmed_at)
select
  p.church_id,
  trim(p.household_name),
  max(p.address_line1), max(p.address_line2), max(p.suburb), max(p.city), max(p.province), max(p.postal_code),
  (array_agg(p.member_pk order by (case when upper(coalesce(p.household_role, '')) = 'HEAD' then 0 else 1 end), p.created_at))[1],
  'IMPORT', 'CONFIRMED', now()
from church_member_profiles p
where nullif(trim(coalesce(p.household_name, '')), '') is not null
  and p.member_pk is not null
  and not exists (select 1 from church_household_members m where m.church_id = p.church_id and m.member_pk = p.member_pk)
group by p.church_id, trim(p.household_name);

insert into church_household_members (household_id, church_id, member_pk, role, status, suggested_reason, confirmed_at)
select h.id, p.church_id, p.member_pk,
  case
    when upper(coalesce(p.household_role, '')) in ('HEAD','SPOUSE','CHILD','PARENT','RELATIVE','LODGER') then upper(p.household_role)
    when h.head_member_pk = p.member_pk then 'HEAD'
    else 'MEMBER'
  end,
  'CONFIRMED', 'import', now()
from church_member_profiles p
join church_households h on h.church_id = p.church_id and h.source = 'IMPORT' and h.name = trim(p.household_name)
where nullif(trim(coalesce(p.household_name, '')), '') is not null
  and p.member_pk is not null
on conflict (household_id, member_pk) do nothing;
