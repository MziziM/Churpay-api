-- Founder 2026-11-20: "so when the church changes them back to their email the pastor can use their email" -> "yes
-- build it". A church could not change the email of its admin login, so a login made with the pastor's email kept
-- that email for good. A change is asked for in the portal and waits here until the NEW address confirms it from the
-- link it is sent; only then does the login's email change and the old address become free.
alter table members add column if not exists pending_email text;
alter table members add column if not exists pending_email_token_hash text;
alter table members add column if not exists pending_email_expires_at timestamptz;
alter table members add column if not exists pending_email_requested_by uuid;
create unique index if not exists idx_members_pending_email_token on members (pending_email_token_hash) where pending_email_token_hash is not null;
