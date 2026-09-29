-- CRM timeline entries can be corrected after they are logged (a wrong photo, a typo in the note). The kind, time and
-- place stay as logged; the entry shows it was edited.
alter table sales_activities add column if not exists edited_at timestamptz;
