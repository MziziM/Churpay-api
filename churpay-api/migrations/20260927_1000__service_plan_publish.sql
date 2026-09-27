-- Founder 2026-09-27: the service plan flow is pick a service -> build the order -> assign the team -> publish.
-- Publishing is the plan's own step now (church_services.published means "open for check-in", not "the team may see
-- the order"). Plans that already had items stay visible to the pastors app, as they were before this change.
alter table church_service_plans add column if not exists published_at timestamptz;
alter table church_service_plans add column if not exists published_by uuid references members(id) on delete set null;
update church_service_plans set published_at = updated_at where published_at is null and jsonb_array_length(items) > 0;
create index if not exists idx_ministry_schedules_service on ministry_schedules (service_id) where service_id is not null;
