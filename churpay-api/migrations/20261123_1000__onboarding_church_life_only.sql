-- Founder 2026-11-23: "on sign up we should add an option to tick chuch life only while the finances shows but not
-- active until they want to use it". A church that ticks it signs up with no bank account. Approval carries the choice
-- onto the church (churches.admin_portal_settings.churchLifeOnly); the church switches giving on later from Finance.
alter table church_onboarding_requests add column if not exists church_life_only boolean not null default false;
