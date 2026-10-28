-- The sign-up form lets the church drag its cover photo too (founder 2026-10-28: "yes add drag on sig up too"); the
-- point (percent across and down) goes to church_looks.cover_focus_x/y at approval.
alter table church_onboarding_requests add column if not exists church_cover_focus_x smallint;
alter table church_onboarding_requests add column if not exists church_cover_focus_y smallint;
