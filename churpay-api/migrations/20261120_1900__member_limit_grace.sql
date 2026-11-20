-- Founder 2026-11-20 (member limits per plan): "what do you think?" -> "yes build it". The limit becomes a prompt, not
-- a wall: when a church passes 80% of its plan it is told once, and when it outgrows the plan it gets 30 days before
-- adding members in the portal is refused. These keep when each of those happened, so each is said once.
alter table churches add column if not exists member_limit_warned_at timestamptz;
alter table churches add column if not exists member_limit_reached_at timestamptz;
