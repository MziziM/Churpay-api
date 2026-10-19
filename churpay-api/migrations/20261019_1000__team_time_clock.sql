-- Clock in for the team (founder 2026-10-19: 'can you clock in system for sales rep and if the work extra hours we able
-- to tell'). Chosen: Mon–Fri 08:00–17:00 with a 1-hour lunch (8 hours of work a day); extra hours asked for beforehand
-- and approved by the owner, paid (1.5×, Sunday or public holiday 2×) or taken as time off, the rep choosing each time;
-- a planned Sunday swapped for a weekday off; where they are saved at clock-in and clock-out only.
alter table team_pay_employees add column if not exists work_days int[] not null default '{1,2,3,4,5}'; -- 1 = Monday … 7 = Sunday
alter table team_pay_employees add column if not exists work_start time not null default '08:00';
alter table team_pay_employees add column if not exists work_end time not null default '17:00';
alter table team_pay_employees add column if not exists lunch_minutes int not null default 60 check (lunch_minutes between 0 and 120);

create table if not exists team_time_entries (
  id uuid primary key default gen_random_uuid(),
  employee_id uuid not null references team_pay_employees(id) on delete cascade,
  clock_in_at timestamptz not null,
  clock_out_at timestamptz,
  in_lat numeric(9,6), in_lng numeric(9,6),
  out_lat numeric(9,6), out_lng numeric(9,6),
  note text,
  edited_by text,           -- the owner corrected a forgotten clock-out
  edit_reason text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  check (clock_out_at is null or clock_out_at > clock_in_at)
);
create index if not exists team_time_entries_employee on team_time_entries (employee_id, clock_in_at desc);
create unique index if not exists team_time_entries_one_open on team_time_entries (employee_id) where clock_out_at is null;

create table if not exists team_extra_hours (
  id uuid primary key default gen_random_uuid(),
  employee_id uuid not null references team_pay_employees(id) on delete cascade,
  kind text not null check (kind in ('EXTRA', 'SUNDAY_SWAP')),
  work_date date not null,          -- the day of the extra work, or the Sunday worked
  minutes int check (minutes is null or minutes between 15 and 960), -- planned extra time (EXTRA)
  off_date date,                    -- the weekday taken off for a Sunday (SUNDAY_SWAP)
  payout text check (payout is null or payout in ('PAY', 'TIME_OFF')),
  reason text not null,
  status text not null default 'REQUESTED' check (status in ('REQUESTED', 'APPROVED', 'DECLINED')),
  requested_by text not null,
  decided_by text, decided_at timestamptz, decline_reason text,
  paid_run_id uuid,                 -- the pay run that paid it (PAY)
  created_at timestamptz not null default now()
);
create index if not exists team_extra_hours_employee on team_extra_hours (employee_id, work_date desc);

-- time off for extra hours is taken as leave
alter table team_leave drop constraint if exists team_leave_kind_check;
alter table team_leave add constraint team_leave_kind_check check (kind in ('ANNUAL', 'SICK', 'FAMILY', 'UNPAID', 'MATERNITY', 'STUDY', 'TIME_OFF'));

-- paid extra hours on the payslip
alter table team_pay_items add column if not exists overtime_cents bigint not null default 0;
alter table team_pay_items add column if not exists overtime_note text;
alter table team_pay_items add column if not exists overtime_request_ids uuid[] not null default '{}';

-- the HR tab hears about them as they happen
do $$
begin
  if to_regclass('team_time_entries') is not null then
    execute 'drop trigger if exists churpay_live on team_time_entries';
    execute 'create trigger churpay_live after insert or update on team_time_entries for each row execute function churpay_live_notify()';
  end if;
  if to_regclass('team_extra_hours') is not null then
    execute 'drop trigger if exists churpay_live on team_extra_hours';
    execute 'create trigger churpay_live after insert or update on team_extra_hours for each row execute function churpay_live_notify()';
  end if;
end $$;
