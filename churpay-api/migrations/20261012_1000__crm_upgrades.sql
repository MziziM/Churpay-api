-- CRM upgrades (founder 2026-10-12, "build all and voicemail button also"):
-- a town or suburb per lead, so visits and reports group by place (the area field held full street addresses), and
-- reps who receive website sign-ups and demo bookings as they arrive (a won church with no rep earned nobody anything).
alter table sales_leads add column if not exists town text;
alter table sales_reps add column if not exists takes_inbound boolean not null default false;
create index if not exists idx_sales_leads_town on sales_leads (lower(town));
-- Researched lists were imported as "Other": churches that came in from a spreadsheet are "Lead research".
update sales_leads l set source = 'RESEARCH', updated_at = now()
 where l.source = 'OTHER'
   and exists (select 1 from sales_activities a where a.lead_id = l.id and a.kind = 'STAGE' and a.note = 'Imported from a spreadsheet');
