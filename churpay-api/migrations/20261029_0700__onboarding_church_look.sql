-- New churches can give their cover photo and welcome line on the sign-up form (founder 2026-10-28: "for new churches
-- can they brand in the form?" → "yes add them"). Kept on the request and copied into church_looks at approval, the
-- same way the logo goes to churches.logo_url.
alter table church_onboarding_requests add column if not exists church_cover_data_url text;
alter table church_onboarding_requests add column if not exists welcome_line text;
