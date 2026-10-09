-- Batch 4 (founder 2026-10-09, "build all by batches"): a church says what kind of request it is (a question, something
-- broken, an idea); several people per church in the CRM; a new rep's first 30 days; a data-retention policy draft.
alter table support_tickets add column if not exists kind text not null default 'QUESTION' check (kind in ('QUESTION', 'PROBLEM', 'IDEA'));

create table if not exists sales_lead_contacts (
  id uuid primary key default gen_random_uuid(),
  lead_id uuid not null references sales_leads(id) on delete cascade,
  full_name text not null,
  role text,                                           -- Senior pastor, Administrator, Treasurer, Elder…
  phone text,
  email text,
  note text,
  created_by text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);
create index if not exists sales_lead_contacts_lead_idx on sales_lead_contacts (lead_id);

alter table sales_reps add column if not exists onboarding jsonb not null default '{}'::jsonb;

insert into company_policies (title, summary, body, sort)
select 'Data retention', 'How long Churpay keeps each kind of record, and what is deleted by itself.', $p$POPIA asks us to keep personal information no longer than we need it. This is how long Churpay keeps each kind of record.

- Members' and churches' records: for as long as the church uses Churpay, and 5 years after a church leaves (tax and 18A records must be kept 5 years). A member who deletes their account is removed at once; their gifts stay on the church's books without their name.
- Gifts, payouts, invoices and statements: 5 years after the financial year they belong to (Companies Act and SARS).
- Support requests and their replies: 2 years after they are closed.
- CRM leads that were lost or never answered: 2 years after the last activity, then the contact details are removed.
- Staff and rep records (contracts, payslips, reviews): 5 years after they leave (BCEA and SARS).
- Sign-in codes and sessions: deleted once used or expired (within 30 days).
- Error reports the platform made about itself: 90 days after they are resolved.
- Bounced-email records: 12 months after they are resolved.
- Notifications to reps and staff: 6 months after they were read.
- Audit logs (who did what in the portals): 5 years.

Every month a job removes what has passed its time (sign-in codes, resolved errors, old bounce records, read notifications). Records that must be kept for the law are never removed by a job; the owner removes them after the period, on the accountant's say-so.$p$, 80
where not exists (select 1 from company_policies where title = 'Data retention');
