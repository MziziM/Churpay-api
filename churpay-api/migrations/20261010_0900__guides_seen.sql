-- Guide blocks in the church admin portal (founder 2026-10-10: "add the blocks that show new users what these
-- functions are for"): each admin dismisses them one by one; the list follows the admin, not the browser.
alter table admin_portal_preferences add column if not exists guides_seen jsonb;
