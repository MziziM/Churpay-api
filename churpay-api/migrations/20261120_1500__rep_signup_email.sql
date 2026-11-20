-- Founder 2026-11-20: "i want to make it special for sales rep everytime we get a sign up by send email to them".
-- The moment a church signs up, the rep whose church it is gets a congratulation email. This column is when it went,
-- so it goes once. Sign-ups from before today are marked as done: nobody gets a burst of old news.
alter table church_onboarding_requests add column if not exists rep_signup_email_at timestamptz;
update church_onboarding_requests set rep_signup_email_at = now() where rep_signup_email_at is null;
