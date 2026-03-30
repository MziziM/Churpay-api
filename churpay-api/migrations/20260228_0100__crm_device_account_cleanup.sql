-- One-time cleanup:
-- Remove legacy CRM/profile rows tied to kiosk/device accounts so
-- device login emails/phones never appear in member CRM surfaces.

do $$
declare
  deleted_count int := 0;
begin
  if to_regclass('public.members') is null then
    raise notice '[crm_device_cleanup] members table missing; skipping.';
    return;
  end if;

  if to_regclass('public.church_member_profiles') is not null then
    delete from church_member_profiles p
    using members m
    where m.id = p.member_pk
      and coalesce(m.account_type, 'PERSONAL') = 'DEVICE';
    get diagnostics deleted_count = row_count;
    raise notice '[crm_device_cleanup] church_member_profiles deleted=%', deleted_count;
  end if;

  if to_regclass('public.church_household_children') is not null then
    delete from church_household_children c
    using members m
    where (m.id = c.parent_member_pk or m.id = c.child_member_pk)
      and coalesce(m.account_type, 'PERSONAL') = 'DEVICE';
    get diagnostics deleted_count = row_count;
    raise notice '[crm_device_cleanup] church_household_children deleted=%', deleted_count;
  end if;

  if to_regclass('public.church_family_relationships') is not null then
    delete from church_family_relationships r
    using members m
    where (m.id = r.member_pk or m.id = r.related_member_pk)
      and coalesce(m.account_type, 'PERSONAL') = 'DEVICE';
    get diagnostics deleted_count = row_count;
    raise notice '[crm_device_cleanup] church_family_relationships deleted=%', deleted_count;
  end if;

  if to_regclass('public.church_group_memberships') is not null then
    delete from church_group_memberships gm
    using members m
    where m.id = gm.member_pk
      and coalesce(m.account_type, 'PERSONAL') = 'DEVICE';
    get diagnostics deleted_count = row_count;
    raise notice '[crm_device_cleanup] church_group_memberships deleted=%', deleted_count;
  end if;

  if to_regclass('public.church_group_meeting_attendance') is not null then
    delete from church_group_meeting_attendance ga
    using members m
    where m.id = ga.member_pk
      and coalesce(m.account_type, 'PERSONAL') = 'DEVICE';
    get diagnostics deleted_count = row_count;
    raise notice '[crm_device_cleanup] church_group_meeting_attendance deleted=%', deleted_count;
  end if;
end $$;
