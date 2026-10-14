-- Payslips are emailed to each person as a PDF (founder 2026-10-14: 'we want to send them via email also'): when it went.
alter table team_pay_items add column if not exists payslip_emailed_at timestamptz;
alter table team_pay_items add column if not exists payslip_emailed_to text;
