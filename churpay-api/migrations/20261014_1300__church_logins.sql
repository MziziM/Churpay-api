-- Church logins (founder 2026-10-14: 'on newlife i want to add angel as admin but angel is a member and she has her
-- account with her email but she wants to use churches email as admin@newlife'; 'small or no small we go that way').
--
-- An admin login belongs to the church, not to a person: its own email (the church's address), its own password, the
-- access it gives, and who uses it. It is a members row with account_type 'OFFICE', so every check that already keeps
-- kiosk logins (DEVICE) out of people lists, counts and giving keeps it out too. The person who uses it keeps their own
-- account as a member. When someone else takes over, the password is reset and the old person's sessions end.

alter table if exists members drop constraint if exists members_account_type_valid;
alter table if exists members
  add constraint members_account_type_valid
  check (account_type in ('PERSONAL', 'DEVICE', 'OFFICE')) not valid;
alter table if exists members validate constraint members_account_type_valid;

-- the person using a church login now (their own member record), and when it was switched off
alter table if exists members add column if not exists used_by_member_pk uuid references members(id) on delete set null;
alter table if exists members add column if not exists login_disabled_at timestamptz;

-- who used each church login and when, so 'who did this' can always be answered after a handover
create table if not exists church_login_holders (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  login_member_pk uuid not null references members(id) on delete cascade,
  member_pk uuid references members(id) on delete set null,
  member_name text,
  started_at timestamptz not null default now(),
  ended_at timestamptz,
  changed_by uuid references members(id) on delete set null
);
create index if not exists idx_church_login_holders_login on church_login_holders (login_member_pk, started_at desc);
