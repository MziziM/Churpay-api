-- The Company tab (founder 2026-10-08: "business values, mission and vision … everything that is needed for a company"
-- → "build all but i should be able to edit"): who Churpay is, the company record, policies the team accepts, goals,
-- owners and the board. Everything is the owner's to edit; the starting words are drafts from the founder's documents.

create table if not exists company_identity (
  id integer primary key default 1 check (id = 1),
  mission text not null default '',
  vision text not null default '',
  values jsonb not null default '[]'::jsonb,          -- [{ title, text, icon }]
  approved_at timestamptz,                             -- null while the words are still the drafts
  updated_by text,
  updated_at timestamptz not null default now()
);
insert into company_identity (id, mission, vision, values) values (1,
  'Help every South African church receive its tithes and offerings digitally and run its whole operation, from members to books, in one affordable system.',
  'One day, the Church will have its own bank: a financial home built by the Kingdom, for the Kingdom.',
  '[{"title":"Trust","text":"We handle God''s money. Be honest, be on time, and never promise what the product does not do.","icon":"shield-check"},
    {"title":"Giving comes first","text":"Churpay started as giving for churches. We lead with giving, then show how the same system runs the rest.","icon":"gift"},
    {"title":"Always a next step","text":"Every conversation ends with a date and an action, written down the same day.","icon":"calendar-check"},
    {"title":"Live churches, not signatures","text":"A church counts when its members give through Churpay, not when a form is filled in.","icon":"building-church"}]'::jsonb)
on conflict (id) do nothing;

create table if not exists company_record_items (
  id uuid primary key default gen_random_uuid(),
  section text not null default 'RECORD' check (section in ('RECORD', 'OWNERS')),
  title text not null,
  detail text,                                         -- what it is
  why text,                                            -- why a company needs it
  status text not null default 'TODO' check (status in ('TODO', 'DONE', 'NOT_YET', 'NOT_NEEDED')),
  reference text,                                      -- the number: registration, tax, policy number
  held_with text,                                      -- who issued it or holds it
  renews_on date,                                      -- next renewal; becomes an HR › Deadlines line
  deadline_kind text not null default 'RENEWAL' check (deadline_kind in ('SARS', 'CIPC', 'LEASE', 'INSURANCE', 'RENEWAL', 'OTHER')),
  deadline_id uuid references company_deadlines(id) on delete set null,
  note text,
  sort integer not null default 100,
  updated_by text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);
insert into company_record_items (section, title, detail, why, status, deadline_kind, sort)
select * from (values
  ('RECORD', 'CIPC registration', 'Registration number, date and the directors on record', 'The company exists in law', 'TODO', 'CIPC', 10),
  ('RECORD', 'CIPC annual return', 'Filed every year within 30 business days of the registration anniversary', 'A company that misses it is deregistered', 'TODO', 'CIPC', 20),
  ('RECORD', 'SARS income tax number', 'The company''s tax reference number', 'Every company is a taxpayer', 'TODO', 'SARS', 30),
  ('RECORD', 'Company tax return (ITR14)', 'Filed every year after the financial year ends', 'Required even when there is no profit', 'TODO', 'SARS', 40),
  ('RECORD', 'PAYE, UIF and SDL', 'Registration as an employer with SARS and the UIF', 'Pay runs deduct them once Churpay is registered', 'NOT_YET', 'SARS', 50),
  ('RECORD', 'VAT', 'Compulsory once income passes R1 million in 12 months', 'Finance and HR › Deadlines watch the R1 million line', 'NOT_YET', 'SARS', 60),
  ('RECORD', 'POPIA Information Officer', 'The person responsible for personal information, registered with the Information Regulator', 'Churpay holds members'' personal and giving data', 'TODO', 'OTHER', 70),
  ('RECORD', 'PAIA manual', 'The published manual on what records Churpay holds and how to ask for them', 'The law asks every private body for one', 'TODO', 'OTHER', 80),
  ('RECORD', 'B-BBEE affidavit', 'Sworn affidavit for an exempted micro enterprise, renewed yearly', 'Larger churches and partners ask for it', 'TODO', 'RENEWAL', 90),
  ('RECORD', 'Bank confirmation letter', 'From the bank, with the company''s account details', 'Paystack, churches and suppliers ask for it', 'TODO', 'OTHER', 100),
  ('RECORD', 'Paystack merchant agreement', 'Churpay''s agreement for processing church giving', 'Every gift runs through it', 'TODO', 'OTHER', 110),
  ('RECORD', 'Insurance', 'Professional liability, cyber and equipment cover', 'Churpay handles payments and data for churches', 'TODO', 'INSURANCE', 120),
  ('RECORD', 'Trademark: Churpay', 'CIPC trade mark for the name and logo (classes 36 and 42)', 'Protects the name and the logo', 'TODO', 'RENEWAL', 130),
  ('OWNERS', 'Memorandum of Incorporation', 'The company''s founding rules, as filed with CIPC', 'Says how shares, directors and decisions work', 'TODO', 'OTHER', 10),
  ('OWNERS', 'Securities register', 'Who holds which shares, kept up to date', 'The Companies Act requires it', 'TODO', 'OTHER', 20),
  ('OWNERS', 'Shareholders'' agreement', 'How owners decide, sell and bring in investors', 'Needed before any investor money comes in', 'TODO', 'OTHER', 30)
) as v(section, title, detail, why, status, deadline_kind, sort)
where not exists (select 1 from company_record_items);

create table if not exists company_files (
  id uuid primary key default gen_random_uuid(),
  owner_kind text not null check (owner_kind in ('ITEM', 'POLICY', 'MINUTE')),
  owner_id uuid not null,
  filename text not null,
  mime text not null,
  size_bytes integer not null,
  data bytea not null,
  uploaded_by text,
  created_at timestamptz not null default now()
);
create index if not exists company_files_owner_idx on company_files (owner_kind, owner_id);

create table if not exists company_policies (
  id uuid primary key default gen_random_uuid(),
  title text not null,
  summary text,
  body text not null default '',
  status text not null default 'DRAFT' check (status in ('DRAFT', 'PUBLISHED', 'RETIRED')),
  version integer not null default 1,                  -- goes up each time it is published again; the team accepts again
  published_at timestamptz,
  sort integer not null default 100,
  updated_by text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);
create table if not exists company_policy_acceptances (
  policy_id uuid not null references company_policies(id) on delete cascade,
  version integer not null,
  email text not null,
  accepted_at timestamptz not null default now(),
  primary key (policy_id, version, email)
);

create table if not exists company_goals (
  id uuid primary key default gen_random_uuid(),
  year integer not null,
  title text not null,
  measure text not null default 'CUSTOM' check (measure in ('PAYING_CHURCHES', 'LIVE_CHURCHES', 'INCOME', 'CUSTOM')),
  target numeric not null default 0,                   -- churches, rand (INCOME) or the goal's own unit
  current_value numeric,                               -- CUSTOM only: the owner keeps it up to date
  unit text,
  owner_name text,
  due_on date,
  note text,
  sort integer not null default 100,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

create table if not exists company_people (
  id uuid primary key default gen_random_uuid(),
  role text not null check (role in ('DIRECTOR', 'SHAREHOLDER', 'DIRECTOR_SHAREHOLDER', 'SECRETARY', 'AUDITOR')),
  full_name text not null,
  email text,
  shares integer not null default 0 check (shares >= 0),
  share_class text not null default 'Ordinary',
  appointed_on date,
  left_on date,
  note text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

create table if not exists company_minutes (
  id uuid primary key default gen_random_uuid(),
  kind text not null default 'BOARD' check (kind in ('BOARD', 'SHAREHOLDERS', 'RESOLUTION')),
  held_on date not null,
  title text not null,
  attendees text,
  body text,
  decisions text,
  created_by text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

-- Starter drafts, written from how Churpay already works. Nothing reaches the team until the owner publishes it.
insert into company_policies (title, summary, body, sort)
select * from (values
('Code of conduct', 'How everyone at Churpay behaves with churches, members and each other.', $p$We serve churches. Pastors trust us with God's money and their members' details, so how we behave matters as much as what we sell.

- Be honest. Never promise what Churpay does not do. If you do not know, say so and find out.
- Be on time. A late or missed meeting with a pastor is a broken promise.
- Respect every church: its denomination, its traditions and its leaders. Do not argue doctrine or politics.
- Dress neatly for church visits and demos.
- No alcohol or anything that brings Churpay's name into question when you represent Churpay.
- Declare any gift or favour worth more than R500 from a church, supplier or partner to the owner.
- Do not sell your own products or services to churches you meet through Churpay.
- Treat everyone at Churpay with respect. Harassment of any kind is not tolerated.

Breaking this code is handled under the Disciplinary policy.$p$, 10),
('Handling church money', 'Churpay never holds or touches a church''s money. How to keep it that way.', $p$Churches give through Churpay; the money goes from the member, through Paystack, straight to the church's own bank account. Churpay staff never hold it.

- Never accept cash, a cheque or an EFT from a church or a member for giving, for any reason.
- Never ask a member or church for a card number, a PIN, an OTP or a banking password. Churpay never needs them.
- Never change a church's bank details for them. The church's own admin does it in their portal, and Paystack checks the account.
- Kit and subscription payments go to Churpay's company account against an invoice, never to a person.
- If a church or member reports a gift that did not arrive, log it and tell the owner the same day.
- Report anything that looks like fraud, a fake church or a misused account to the owner at once.

Breaking this policy is serious misconduct.$p$, 20),
('Privacy and member data (POPIA)', 'Members'' personal and giving details are used only to serve their church.', $p$Churpay holds members' names, phone numbers, addresses and giving records for their churches. Under POPIA we may use them only for the purpose they were given.

- Use member and church data only to do your work for that church.
- Never export, copy, photograph or share member lists or giving records outside Churpay.
- Use the Demo Church for demos, screenshots and training, never a real church.
- Do not discuss what a church or a member gives with anyone outside that church's leadership.
- Lock your phone and laptop. Sign out of the portal on shared devices.
- If data may have been lost, leaked or seen by the wrong person, tell the Information Officer within 24 hours.

The Information Officer is named on the Company record.$p$, 30),
('Leave', 'Annual, sick and family responsibility leave, as the BCEA sets out.', $p$Leave follows the Basic Conditions of Employment Act.

- Annual leave: 15 working days a year for a five-day week, building up month by month.
- Sick leave: 30 working days in every three-year cycle (one day for every 26 worked in the first six months). A medical certificate is needed for more than two days in a row, or twice in eight weeks.
- Family responsibility leave: 3 days a year, for the birth of your child, a child's illness, or the death of a close family member.
- Maternity and parental leave as the law provides.

Ask for leave in the app (Claims and leave) at least two weeks ahead for annual leave, or as soon as you can for sick and family leave. Leave is approved by the owner or the HR person.$p$, 40),
('Expense claims', 'Money you spend for Churpay is paid back with your next pay.', $p$- Claim only what you spent for Churpay's work: travel to churches, data, printing, approved events.
- Send the claim from the app (Claims and leave) with a photo of the slip, within 30 days.
- Travel is claimed per kilometre at the rate the owner sets, with the trip's reason.
- Approved claims are paid back with the next pay run, untaxed.
- Personal costs, fines and traffic penalties are not paid back.
- A false claim is dishonesty and is handled under the Disciplinary policy.$p$, 50),
('Disciplinary', 'A fair process before any action, as the Labour Relations Act asks.', $p$Churpay follows a fair procedure (Labour Relations Act, Schedule 8).

- Small matters: a conversation and a verbal warning, written down.
- Repeated or more serious matters: a written warning, then a final written warning. Warnings stay on file for 6 months (12 for a final warning).
- Serious misconduct, such as theft, fraud, taking church money, misusing member data or violence, can lead to dismissal after a hearing.
- Before any warning or hearing you are told what you are accused of, in writing, and you may answer and bring a colleague.
- Poor performance is handled first with clear targets, help and time to improve.

Warnings are kept in HR › Team › Documents.$p$, 60),
('Social media', 'What you may post about Churpay and the churches we serve.', $p$- Speak for Churpay only where the owner has said you may. Churpay's own pages are run by the owner.
- Never post a church's or a member's details, giving, photos or screenshots without the church's written permission.
- Share Churpay's posts and your own work freely, using the Demo Church in any screenshot.
- Do not argue with churches, members or competitors online. Pass complaints to the owner.
- What you post in your own name still reflects on Churpay. Keep it respectful.$p$, 70)
) as v(title, summary, body, sort)
where not exists (select 1 from company_policies);
