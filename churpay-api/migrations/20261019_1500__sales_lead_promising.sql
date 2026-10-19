-- A rep marks a church promising after a good call (founder 2026-10-19: 'we dont have promising on our crm?' → 'yes build
-- both'): who marked it and when. It adds to the lead's score and always shows on the Promising pill.
alter table sales_leads add column if not exists promising_at timestamptz;
alter table sales_leads add column if not exists promising_by text;
