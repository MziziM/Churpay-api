-- Growth › App shows which app versions are in use (founder 2026-12-10: "and versions that are active we need to see").
-- The app sends its store version and the over-the-air update it runs each time it registers its push token.
alter table push_tokens add column if not exists app_version text;
alter table push_tokens add column if not exists app_update_id text;
alter table push_tokens add column if not exists app_update_at timestamptz;
