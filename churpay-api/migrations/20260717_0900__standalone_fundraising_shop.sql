-- Make the fundraising shop independent from Projects.
-- Existing products and orders keep their destination by inheriting the old project's fund.

alter table project_items
  add column if not exists fund_id uuid references funds(id);

update project_items i
set fund_id = p.fund_id
from church_projects p
where i.fund_id is null
  and p.id = i.project_id
  and p.church_id = i.church_id;

alter table project_items
  alter column fund_id set not null,
  alter column project_id drop not null,
  alter column fee_bearer set default 'BAKED';

update project_items
set project_id = null,
    fee_bearer = 'BAKED',
    updated_at = now();

create index if not exists project_items_church_fund_idx
  on project_items (church_id, fund_id, status);

alter table project_orders
  add column if not exists fund_id uuid references funds(id);

update project_orders o
set fund_id = i.fund_id
from project_items i
where o.fund_id is null
  and i.id = o.item_id
  and i.church_id = o.church_id;

alter table project_orders
  alter column fund_id set not null,
  alter column project_id drop not null;

update project_orders
set project_id = null,
    updated_at = now();

create index if not exists project_orders_church_fund_status_idx
  on project_orders (church_id, fund_id, status);
