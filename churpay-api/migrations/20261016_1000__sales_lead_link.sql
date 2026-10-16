-- A church's Facebook page or website on the lead (founder 2026-10-16: 'found a way of getting churches which is
-- facebook … how can we do it on crm to add link of church then get needed details').
alter table sales_leads add column if not exists link text;
create index if not exists sales_leads_link_lower on sales_leads (lower(link)) where link is not null;
