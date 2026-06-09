alter table church_payroll_employees
  drop constraint if exists church_payroll_employees_pay_type_check;

alter table church_payroll_employees
  add constraint church_payroll_employees_pay_type_check
  check (pay_type in ('MONTHLY', 'HOURLY', 'STIPEND', 'HONORARIUM'));
