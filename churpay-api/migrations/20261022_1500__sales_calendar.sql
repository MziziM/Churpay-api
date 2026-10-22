-- CRM calendar (founder 2026-10-22: "yes build all four"): the driving time to and from a church, when the rep knows
-- it is not the usual 30 minutes (an hour across the city). Null means the usual.
alter table sales_leads add column if not exists drive_minutes integer check (drive_minutes is null or (drive_minutes >= 0 and drive_minutes <= 240));
create index if not exists idx_sales_leads_owner_next_step on sales_leads (lower(owner_email), next_step_at) where next_step_at is not null;
