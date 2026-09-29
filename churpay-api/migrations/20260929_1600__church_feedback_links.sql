-- Ratings from churches that are already on Churpay, not only from a rep's leads: a feedback link can belong to a
-- church directly. The owner asks every live church at once (emailed to its pastor and admins); answers land in the
-- same place as the reps' links.
alter table sales_feedback_links alter column lead_id drop not null;
alter table sales_feedback_links add column if not exists church_id uuid references churches(id) on delete cascade;
alter table sales_feedback_links drop constraint if exists sales_feedback_links_lead_or_church;
alter table sales_feedback_links add constraint sales_feedback_links_lead_or_church check (lead_id is not null or church_id is not null);
create index if not exists idx_sales_feedback_links_church on sales_feedback_links (church_id, created_at desc);

alter table sales_feedback_responses alter column lead_id drop not null;
alter table sales_feedback_responses add column if not exists church_id uuid references churches(id) on delete cascade;
create index if not exists idx_sales_feedback_responses_church on sales_feedback_responses (church_id, created_at desc);

-- answers already given through a lead that became a church count for that church too
update sales_feedback_responses f set church_id = l.church_id
from sales_leads l where l.id = f.lead_id and f.church_id is null and l.church_id is not null;
