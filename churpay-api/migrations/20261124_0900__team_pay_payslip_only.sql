-- Founder 2026-11-24: "as much as taking payslips as ceo i am not earning anything in finance it shouldnt appear as
-- i got paid". A team member can be payslip only: the payslip is still made, but no money leaves the bank for them,
-- so Finance does not count their pay as a cost and the bank upload file leaves them out.
alter table team_pay_employees add column if not exists payslip_only boolean not null default false;
