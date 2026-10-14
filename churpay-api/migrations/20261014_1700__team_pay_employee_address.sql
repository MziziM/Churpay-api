-- Each team member's home address, printed on their payslip (founder 2026-10-14: 'add address for team').
alter table team_pay_employees add column if not exists address text;
