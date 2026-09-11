-- Household apologies (member app lock 2026-09-11): who is staying away and until when.
alter table church_apologies add column if not exists attendees jsonb;
alter table church_apologies add column if not exists until_date date;
