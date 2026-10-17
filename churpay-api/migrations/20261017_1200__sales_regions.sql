-- City and province on every church in the CRM, for filtering and for the regions each rep will service (founder
-- 2026-10-17: 'can we filter churches in crm with city and provinces for future when we add other sales'). Read from
-- the town, the address or Google Maps; the rep can correct both on the lead. region_read_at marks a lead already read,
-- so the daily fill does not keep re-reading addresses it cannot place.
alter table sales_leads add column if not exists city text;
alter table sales_leads add column if not exists province text;
alter table sales_leads add column if not exists region_read_at timestamptz;
create index if not exists sales_leads_region on sales_leads (province, city);
alter table sales_found add column if not exists city text;
alter table sales_found add column if not exists province text;
