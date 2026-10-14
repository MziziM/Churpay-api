-- Churpay's contact details on every payslip (founder 2026-10-14: 'churpay address and contact details wont show on
-- payslip'): payroll email, phone and the company registration number, next to the address already kept.
alter table team_pay_settings add column if not exists employer_email text;
alter table team_pay_settings add column if not exists employer_phone text;
alter table team_pay_settings add column if not exists registration_number text;
