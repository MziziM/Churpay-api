-- Founder 2026-09-29, after a merge lost his pastor-app sign-in: a merge can be undone for 30 days. What undo needs
-- (both records and profiles as they were, the rows that moved) is kept here, never sent to any page.
alter table member_merges add column if not exists restore_data jsonb;
alter table member_merges add column if not exists undone_at timestamptz;
alter table member_merges add column if not exists undone_by uuid references members(id) on delete set null;
