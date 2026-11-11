-- Add a church from the owner portal (founder 2026-11-11): Churches › Add a church sends the same five-step sign-up as
-- churpay.com/onboarding; this keeps the owner's email so Churches › Onboarding can say "Added by Churpay".
alter table church_onboarding_requests add column if not exists added_by text;
