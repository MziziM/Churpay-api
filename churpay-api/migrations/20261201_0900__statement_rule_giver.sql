-- EFT gifts linked to the person who gave (founder 2026-12-01: "people will continue to use eft ... link them ... so
-- their profiles will show the tithes and offering"). A remembered bank text can also remember who gave, so the same
-- person's EFT next month is linked without asking.
alter table church_statement_rules add column if not exists member_pk uuid references members(id) on delete set null;
