-- Payroll staff beyond what the plan includes (5 on Growth, 15 on Church+) are a line of their own on the invoice,
-- like extra branches.
alter table church_subscription_invoices
  add column if not exists extra_payroll_staff integer not null default 0,
  add column if not exists payroll_addon_cents integer not null default 0;
