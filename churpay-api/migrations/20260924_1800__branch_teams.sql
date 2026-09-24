-- Branches stage 2 (founder 2026-09-24): a staff member, pastor or kiosk tablet can be limited to one or more
-- branches. No rows for a person = the whole church (everyone today keeps what they have).
create table if not exists church_staff_branches (
  church_id uuid not null references churches(id) on delete cascade,
  member_id uuid not null references members(id) on delete cascade,
  campus_id uuid not null references church_campuses(id) on delete cascade,
  created_by uuid,
  created_at timestamptz not null default now(),
  primary key (member_id, campus_id)
);
create index if not exists idx_church_staff_branches_church on church_staff_branches (church_id, member_id);
