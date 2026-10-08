-- A booked demo can be postponed (founder 2026-10-08: "what happens if booking is postponed?" → "yes build it"):
-- each move is counted, and a church that moved its demo twice shows as cooling in the CRM.
alter table sales_leads add column if not exists postponed_count integer not null default 0;
