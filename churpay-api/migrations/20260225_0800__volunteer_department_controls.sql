-- Volunteer department controls + member terms acceptance workflow.
-- Additive changes; safe for existing production data.

alter table if exists church_ministry_roles
  add column if not exists volunteer_app_sections jsonb not null default '["volunteer","checkin","apologies","prayer","children"]'::jsonb,
  add column if not exists volunteer_alert_scope text not null default 'ASSIGNED_ONLY',
  add column if not exists volunteer_alert_include_location boolean not null default true,
  add column if not exists member_terms_required boolean not null default false,
  add column if not exists member_terms_version int not null default 1,
  add column if not exists member_terms_title text,
  add column if not exists member_terms_text text;

alter table if exists volunteer_role_terms
  add column if not exists member_terms_status text not null default 'NOT_REQUIRED',
  add column if not exists member_terms_version int,
  add column if not exists member_terms_accepted_at timestamptz,
  add column if not exists member_terms_updated_at timestamptz;

-- Backfill active/review terms when role requires acceptance.
update volunteer_role_terms t
set
  member_terms_status = 'PENDING',
  member_terms_version = coalesce(nullif(t.member_terms_version, 0), nullif(r.member_terms_version, 0), 1),
  member_terms_updated_at = coalesce(t.member_terms_updated_at, now())
from church_ministry_roles r
where r.church_id = t.church_id
  and r.id = t.ministry_role_id
  and t.status in ('ACTIVE', 'REVIEW_DUE')
  and coalesce(r.member_terms_required, false) = true
  and (t.member_terms_status is null or upper(t.member_terms_status) in ('', 'NOT_REQUIRED'));

create index if not exists idx_volunteer_terms_member_terms_status
  on volunteer_role_terms (church_id, member_terms_status, updated_at desc);
