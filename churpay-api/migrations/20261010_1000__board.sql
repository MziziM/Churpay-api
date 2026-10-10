-- The owner's Board tab (founder 2026-10-10: run it "like a multibillion-dollar company"): the measurement layer on
-- top of Finance and the CRM. The numbers are computed live; these tables hold what only the owner can say.
create table if not exists board_targets (
  metric text not null,                 -- payingChurches | mrrCents | gpvCents | newPaying | churnPct | nrrPct | cacCents | grossMarginPct
  month date not null,                  -- first day of the month
  value numeric(16,2) not null,
  note text,
  updated_by text,
  updated_at timestamptz not null default now(),
  primary key (metric, month)
);

create table if not exists board_risks (
  id uuid primary key default gen_random_uuid(),
  title text not null,
  detail text,
  owner text,                            -- who carries it (name or email)
  likelihood smallint not null default 3 check (likelihood between 1 and 5),
  impact smallint not null default 3 check (impact between 1 and 5),
  mitigation text,
  status text not null default 'OPEN' check (status in ('OPEN', 'WATCH', 'CLOSED')),
  review_on date,
  created_by text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

create table if not exists board_decisions (
  id uuid primary key default gen_random_uuid(),
  decided_on date not null default current_date,
  decision text not null,
  why text,
  owner text,
  revisit_on date,
  created_by text,
  created_at timestamptz not null default now()
);

-- the monthly investor update: the numbers are drawn live for the month; the owner's words are kept here
create table if not exists board_updates (
  month date primary key,
  narrative text,
  asks text,                             -- what the owner asks investors for this month
  published_at timestamptz,
  updated_by text,
  updated_at timestamptz not null default now()
);

-- the starting risk register (every one is a real Churpay risk the founder knows; edit or close them)
insert into board_risks (title, detail, owner, likelihood, impact, mitigation, status)
select * from (values
  ('Key-person risk', 'The founder builds, sells, supports and runs the company; a week off stops most of it.', 'Founder', 4, 5, 'Standby person trained (done); runbooks in Company › Documents; first hire that is not the founder.', 'OPEN'),
  ('Paystack dependency', 'Every online gift and payout goes through one provider; an outage or a policy change stops giving.', 'Founder', 2, 5, 'Fee check nightly; keep the second provider path alive; CP Bank plan long term.', 'WATCH'),
  ('Churches churn after the free months', 'A church on free months may not pay when they end.', 'Sales', 3, 4, 'Win-back steps at day 1 and day 30 (built); value shown on the first invoice; rep follow-up in week two.', 'OPEN'),
  ('Cash runway', 'Costs exceed income until the paying base is larger; a slow sales quarter shortens the runway.', 'Founder', 3, 5, 'Runway on Today; monthly forecast on the Board; raise before six months of cash remain.', 'OPEN'),
  ('POPIA and child data', 'Members’ and children’s personal data; a breach is a legal and trust failure.', 'Founder', 2, 5, 'Data retention job, incident register, access roles, passkeys; annual review.', 'WATCH'),
  ('SARS and company compliance', 'Public officer, tax clearance, provisional tax and CIPC returns still being set up.', 'Founder', 3, 3, 'Company › Record checklist with deadlines; accountant engaged.', 'OPEN')
) as v(title, detail, owner, likelihood, impact, mitigation, status)
where not exists (select 1 from board_risks);
