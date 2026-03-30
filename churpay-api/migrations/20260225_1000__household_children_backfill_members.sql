-- Backfill legacy household child rows that were saved without child_member_pk.
-- This creates member records and links them back to church_household_children,
-- then ensures CRM profiles exist for those child members.

do $$
declare
  child_row record;
  new_child_member_pk uuid;
  parent_name text;
begin
  if to_regclass('public.church_household_children') is null
    or to_regclass('public.members') is null then
    return;
  end if;

  for child_row in
    select
      c.id,
      c.church_id,
      c.parent_member_pk,
      c.child_name,
      c.date_of_birth,
      c.relationship,
      c.created_by,
      c.updated_by
    from church_household_children c
    where c.child_member_pk is null
    order by c.created_at asc, c.id asc
  loop
    insert into members (
      full_name,
      phone,
      email,
      password_hash,
      role,
      church_id,
      date_of_birth,
      profile_claimed_at,
      profile_claim_source,
      created_at,
      updated_at
    )
    values (
      coalesce(nullif(trim(child_row.child_name), ''), concat('Child ', substr(child_row.id::text, 1, 8))),
      null,
      null,
      '$2a$10$vWf4NKc.XSy6z123R0fry.fnfBtdUCe7NiQ5H.yN0utTvnixFy7gW',
      'member',
      child_row.church_id,
      child_row.date_of_birth,
      null,
      'IMPORTED',
      now(),
      now()
    )
    returning id into new_child_member_pk;

    update church_household_children c
    set
      child_member_pk = new_child_member_pk,
      updated_at = now(),
      updated_by = coalesce(child_row.updated_by, child_row.created_by, c.updated_by)
    where c.id = child_row.id;

    select m.full_name
      into parent_name
    from members m
    where m.id = child_row.parent_member_pk
      and m.church_id = child_row.church_id
    limit 1;

    insert into church_member_profiles (
      church_id,
      member_pk,
      household_name,
      household_role,
      ministry_tags,
      join_date,
      notes,
      created_by,
      updated_by,
      created_at,
      updated_at
    )
    values (
      child_row.church_id,
      new_child_member_pk,
      parent_name,
      coalesce(nullif(trim(child_row.relationship), ''), 'CHILD'),
      '["children"]'::jsonb,
      current_date,
      'Auto-backfilled from legacy household child record.',
      child_row.created_by,
      child_row.updated_by,
      now(),
      now()
    )
    on conflict (church_id, member_pk)
    do update set
      household_name = coalesce(church_member_profiles.household_name, excluded.household_name),
      household_role = coalesce(church_member_profiles.household_role, excluded.household_role),
      ministry_tags = case
        when coalesce(church_member_profiles.ministry_tags, '[]'::jsonb) @> '["children"]'::jsonb
          then coalesce(church_member_profiles.ministry_tags, '[]'::jsonb)
        else coalesce(church_member_profiles.ministry_tags, '[]'::jsonb) || '["children"]'::jsonb
      end,
      updated_by = coalesce(excluded.updated_by, church_member_profiles.updated_by),
      updated_at = now();
  end loop;
end $$;
