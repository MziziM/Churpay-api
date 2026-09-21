-- Sales CRM: calendar feed, message templates, monthly targets and the SMS nudge.

-- A private calendar address per person (webcal/ICS). The token is the only key, so it is long and can be rotated.
alter table sales_reps
  add column if not exists calendar_token text,
  add column if not exists monthly_target integer not null default 10,     -- paid churches aimed for in a month
  add column if not exists digest_sms_enabled boolean not null default true;

update sales_reps
set calendar_token = replace(gen_random_uuid()::text, '-', '') || replace(gen_random_uuid()::text, '-', '')
where calendar_token is null;

create unique index if not exists idx_sales_reps_calendar_token
  on sales_reps (calendar_token)
  where calendar_token is not null;

-- one SMS nudge per person per day rides on the digest's own log row
alter table sales_digest_log
  add column if not exists sms_sent boolean not null default false;

-- Messages the team sends again and again. owner_email null = shared with everyone (the owner's to edit);
-- otherwise it belongs to that rep alone. Placeholders: {{contact}} {{church}} {{rep}} {{link}} {{when}}.
create table if not exists sales_templates (
  id uuid primary key default gen_random_uuid(),
  channel text not null,                           -- WHATSAPP | EMAIL
  name text not null,
  subject text,                                    -- email only
  body text not null,
  owner_email text,
  active boolean not null default true,
  sort_order integer not null default 0,
  created_by text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

create index if not exists idx_sales_templates_owner
  on sales_templates (lower(owner_email), channel, sort_order);

insert into sales_templates (channel, name, subject, body, sort_order, created_by)
select v.channel, v.name, v.subject, v.body, v.sort_order, 'system'
from (values
  ('WHATSAPP', 'Introduction', null,
   'Good day {{contact}}, this is {{rep}} from Churpay. We help churches like {{church}} receive tithes and offerings by card or EFT, record the cash, and see every rand in one place. May I show you in 20 minutes this week?', 10),
  ('WHATSAPP', 'After a missed call', null,
   'Good day {{contact}}, I tried to call you today about Churpay for {{church}}. When is a good time to talk? {{rep}}', 20),
  ('WHATSAPP', 'Demo confirmation', null,
   'Good day {{contact}}, confirming our Churpay demo for {{church}} on {{when}}. It takes about 30 minutes. If the time no longer suits, tell me and we will move it. {{rep}}', 30),
  ('WHATSAPP', 'Signup link', null,
   'Good day {{contact}}, thank you for your time. Here is the link to register {{church}} on Churpay: {{link}} It takes about 10 minutes and the first 30 days are free. I am here if you get stuck. {{rep}}', 40),
  ('WHATSAPP', 'Trial check-in', null,
   'Good day {{contact}}, how is {{church}} finding Churpay so far? If anything is unclear I can walk your team through it this week. {{rep}}', 50),
  ('EMAIL', 'Introduction', 'Churpay for {{church}}',
   E'Good day {{contact}},\n\nMy name is {{rep}} and I work with churches on Churpay. It lets {{church}} receive tithes and offerings by card or EFT, record the cash that is counted after the service, and see all of it in one place with statements for your members.\n\nMay I show you in a 20 minute call this week?\n\nKind regards,\n{{rep}}\nChurpay', 10),
  ('EMAIL', 'After the demo', 'Next steps for {{church}}',
   E'Good day {{contact}},\n\nThank you for your time today. To register {{church}}, use this link: {{link}}\n\nIt takes about 10 minutes and the first 30 days are free. I will check in with you once you are set up, and you can reply to this email with any question.\n\nKind regards,\n{{rep}}\nChurpay', 20)
) as v(channel, name, subject, body, sort_order)
where not exists (
  select 1 from sales_templates t where t.owner_email is null and t.channel = v.channel and t.name = v.name
);
