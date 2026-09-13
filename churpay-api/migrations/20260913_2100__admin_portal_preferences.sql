-- Per-admin portal preferences (beta Home layout: which blocks show, in what order, and the giving range).
create table if not exists admin_portal_preferences (
  church_id uuid not null,
  member_pk uuid not null,
  home_layout jsonb,
  updated_at timestamptz not null default now(),
  primary key (church_id, member_pk)
);
