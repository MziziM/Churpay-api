-- The email on a person's CRM signature when it is not the one they sign in with (founder 2026-10-12: the owner signs
-- in as super@churpay.com but writes to churches from his own address; changing it on the Owner row was refused).
alter table sales_reps add column if not exists contact_email text;
