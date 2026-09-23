-- A staff title shown beside the access role. An associate pastor signs in with the Pastor role (same access, every
-- pastor check already covers them) and carries the title "Associate pastor" so the office can tell them apart.
alter table members add column if not exists staff_title text;
