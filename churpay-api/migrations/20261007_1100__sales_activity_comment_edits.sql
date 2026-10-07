-- CRM (founder 2026-10-07: "add edit on comments"): a comment can be corrected; edited_at shows it was changed.
alter table sales_activity_comments add column if not exists edited_at timestamptz;
