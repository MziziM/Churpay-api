-- Posters name the pastor or a contact person (founder 2026-10-17: 'can it read also posters'); Found keeps it and the
-- lead gets it as its contact.
alter table sales_found add column if not exists contact_name text;
