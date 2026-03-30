-- ChurPay Growth: household children linked to parent member profiles.

create extension if not exists pgcrypto;

create table if not exists church_household_children (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  parent_member_pk uuid not null references members(id) on delete cascade,
  child_member_pk uuid references members(id) on delete set null,
  child_name text,
  date_of_birth date,
  gender text not null default 'UNSPECIFIED',
  relationship text not null default 'CHILD',
  school_grade text,
  notes text,
  active boolean not null default true,
  created_by uuid references members(id) on delete set null,
  updated_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint church_household_children_gender_valid check (
    upper(coalesce(gender, 'UNSPECIFIED')) in ('MALE', 'FEMALE', 'OTHER', 'UNSPECIFIED')
  ),
  constraint church_household_children_child_required check (
    coalesce(nullif(trim(coalesce(child_name, '')), ''), child_member_pk::text) is not null
  )
);

create index if not exists idx_church_household_children_parent
  on church_household_children (church_id, parent_member_pk, active, created_at desc);

create index if not exists idx_church_household_children_child_member
  on church_household_children (church_id, child_member_pk)
  where child_member_pk is not null;

create index if not exists idx_church_household_children_dob
  on church_household_children (church_id, date_of_birth)
  where date_of_birth is not null;

create unique index if not exists idx_church_household_children_unique_linked
  on church_household_children (church_id, parent_member_pk, child_member_pk)
  where child_member_pk is not null;

