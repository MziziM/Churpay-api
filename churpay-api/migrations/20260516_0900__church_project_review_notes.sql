alter table church_projects
  add column if not exists review_comment text,
  add column if not exists review_criteria jsonb not null default '{}'::jsonb,
  add column if not exists reviewed_at timestamptz,
  add column if not exists reviewed_by uuid references members(id) on delete set null;
