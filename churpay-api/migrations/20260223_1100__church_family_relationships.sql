-- Family graph for church members (tree/relationship model).
-- Keeps household links backward-compatible while enabling richer family analytics.

create extension if not exists pgcrypto;

create table if not exists church_family_relationships (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  pair_key uuid not null default gen_random_uuid(),
  member_pk uuid not null references members(id) on delete cascade,
  related_member_pk uuid not null references members(id) on delete cascade,
  relationship_type text not null,
  notes text,
  source text not null default 'MANUAL',
  active boolean not null default true,
  created_by uuid references members(id) on delete set null,
  updated_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint church_family_relationships_not_self check (member_pk <> related_member_pk),
  constraint church_family_relationships_type_valid check (
    relationship_type in (
      'SPOUSE',
      'PARENT',
      'CHILD',
      'MOTHER',
      'FATHER',
      'SIBLING',
      'BROTHER',
      'SISTER',
      'GUARDIAN',
      'GRANDPARENT',
      'GRANDCHILD',
      'AUNT_UNCLE',
      'NIECE_NEPHEW',
      'COUSIN',
      'IN_LAW',
      'STEP_PARENT',
      'STEP_CHILD',
      'OTHER'
    )
  ),
  constraint church_family_relationships_source_valid check (
    source in ('MANUAL', 'RECIPROCAL', 'HOUSEHOLD_IMPORT', 'SYSTEM')
  ),
  constraint church_family_relationships_unique_edge unique (
    church_id,
    member_pk,
    related_member_pk,
    relationship_type
  )
);

create index if not exists idx_church_family_relationships_member
  on church_family_relationships (church_id, member_pk, active, relationship_type, created_at desc);

create index if not exists idx_church_family_relationships_related
  on church_family_relationships (church_id, related_member_pk, active, relationship_type, created_at desc);

create index if not exists idx_church_family_relationships_pair
  on church_family_relationships (church_id, pair_key, active);

-- Seed family graph from existing household child links where a child member exists.
do $$
begin
  if to_regclass('public.church_household_children') is null then
    return;
  end if;

  with base as (
    select
      c.church_id,
      c.parent_member_pk,
      c.child_member_pk,
      gen_random_uuid() as pair_key,
      coalesce(c.notes, null) as notes,
      c.created_by,
      c.updated_by,
      c.created_at,
      c.updated_at
    from church_household_children c
    where c.child_member_pk is not null
  ),
  edges as (
    select
      b.church_id,
      b.pair_key,
      b.parent_member_pk as member_pk,
      b.child_member_pk as related_member_pk,
      'CHILD'::text as relationship_type,
      b.notes,
      'HOUSEHOLD_IMPORT'::text as source,
      true as active,
      b.created_by,
      b.updated_by,
      coalesce(b.created_at, now()) as created_at,
      coalesce(b.updated_at, now()) as updated_at
    from base b

    union all

    select
      b.church_id,
      b.pair_key,
      b.child_member_pk as member_pk,
      b.parent_member_pk as related_member_pk,
      'PARENT'::text as relationship_type,
      b.notes,
      'HOUSEHOLD_IMPORT'::text as source,
      true as active,
      b.created_by,
      b.updated_by,
      coalesce(b.created_at, now()) as created_at,
      coalesce(b.updated_at, now()) as updated_at
    from base b
  )
  insert into church_family_relationships (
    church_id,
    pair_key,
    member_pk,
    related_member_pk,
    relationship_type,
    notes,
    source,
    active,
    created_by,
    updated_by,
    created_at,
    updated_at
  )
  select
    e.church_id,
    e.pair_key,
    e.member_pk,
    e.related_member_pk,
    e.relationship_type,
    e.notes,
    e.source,
    e.active,
    e.created_by,
    e.updated_by,
    e.created_at,
    e.updated_at
  from edges e
  on conflict (church_id, member_pk, related_member_pk, relationship_type)
  do nothing;
end $$;
