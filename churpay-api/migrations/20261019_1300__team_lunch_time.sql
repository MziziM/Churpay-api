-- When lunch is taken (founder 2026-10-19: 'sine takes break at 11 -12'): a set lunch time on each person's hours. Empty
-- means no set time (the hour comes off once more than 5 hours were worked).
alter table team_pay_employees add column if not exists lunch_start time;
