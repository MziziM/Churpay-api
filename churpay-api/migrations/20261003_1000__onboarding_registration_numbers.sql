-- Sign-up asks for the numbers Paystack checks a South African bank account against (founder 2026-10-03): the church's
-- registration (CIPC or NPO) number and the representative's SA ID number. Before this the documents were uploaded but
-- the numbers on them were never captured, so every bank check waited for the owner to read and type them.
alter table church_onboarding_requests add column if not exists registration_number text;
alter table church_onboarding_requests add column if not exists representative_id_number text;
