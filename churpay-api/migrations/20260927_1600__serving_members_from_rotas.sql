-- Founder 2026-09-27 (Serving simplified): a team's people are its volunteer terms. Churches rostered people onto
-- Sunday teams without ever adding them to the team, so teams looked empty. Anyone rostered on a team in the last
-- 180 days (and not declined) joins that team once, on its plain 'Member' role, 12 months from today, and the team
-- shows on their People profile like every other way of joining.
insert into church_ministry_roles (church_id, ministry_id, role_name, default_term_months, active)
select distinct ms.church_id, ms.ministry_id, 'Member', 12, true
from ministry_schedule_assignments a
join ministry_schedules ms on ms.id = a.schedule_id
join church_ministries m on m.id = ms.ministry_id and m.active
where a.status <> 'DECLINED' and ms.schedule_date >= current_date - 180
on conflict (church_id, ministry_id, lower(role_name)) do update set active = true;

with pairs as (
  select distinct a.church_id, a.member_pk, mb.member_id, ms.ministry_id
  from ministry_schedule_assignments a
  join ministry_schedules ms on ms.id = a.schedule_id
  join church_ministries m on m.id = ms.ministry_id and m.active
  join members mb on mb.id = a.member_pk and mb.deleted_at is null
  where a.status <> 'DECLINED' and ms.schedule_date >= current_date - 180
    and not exists (
      select 1 from volunteer_role_terms v
      where v.church_id = a.church_id and v.member_pk = a.member_pk and v.ministry_id = ms.ministry_id
        and upper(v.status) in ('ACTIVE', 'REVIEW_DUE')
    )
), joined as (
  insert into volunteer_role_terms (church_id, member_pk, member_id, ministry_id, ministry_role_id, role_type, start_date, end_date,
    term_length_months, status, training_completed, member_terms_status)
  select p.church_id, p.member_pk, p.member_id, p.ministry_id, r.id, 'MEMBER', current_date, (current_date + interval '12 months')::date,
    12, 'ACTIVE', false, 'NOT_REQUIRED'
  from pairs p
  join church_ministry_roles r on r.church_id = p.church_id and r.ministry_id = p.ministry_id and lower(r.role_name) = 'member'
  on conflict do nothing
  returning church_id, member_pk, ministry_id
)
update church_member_profiles cp
set ministry_tags = coalesce(cp.ministry_tags, '[]'::jsonb) || (
      select coalesce(jsonb_agg(distinct m.name), '[]'::jsonb)
      from joined j join church_ministries m on m.id = j.ministry_id
      where j.church_id = cp.church_id and j.member_pk = cp.member_pk
        and not exists (
          select 1 from jsonb_array_elements_text(coalesce(cp.ministry_tags, '[]'::jsonb)) t(v) where lower(trim(t.v)) = lower(m.name)
        )
    ),
    updated_at = now()
where exists (select 1 from joined j where j.church_id = cp.church_id and j.member_pk = cp.member_pk);
