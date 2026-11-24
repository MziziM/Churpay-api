-- Church payroll emails each person their payslip (founder 2026-11-24: "theres no email payslip"), as the owner
-- portal does for Churpay's own team. When it went and to which address is kept on the payslip line.
alter table church_payroll_items add column if not exists payslip_emailed_at timestamptz;
alter table church_payroll_items add column if not exists payslip_emailed_to text;
