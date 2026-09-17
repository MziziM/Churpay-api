-- Commission for sales reps, and the link that ties a church to the rep who brought it in.
--
-- The rule (pricing workbook, "Rep Commission"): a flat amount per church, earned once, when the church's first paid
-- subscription payment clears after its trial. R300 Growth monthly, R600 Church+ monthly, R1,000 any annual plan,
-- nothing for Starter; R2,000 on top in a month with ten or more paid churches. The amounts live on the rep so a
-- second rep can be on different terms, and each commission row keeps the amount it was earned at.
alter table sales_reps
  add column if not exists referral_code text,
  add column if not exists commission_growth_cents integer not null default 30000,
  add column if not exists commission_church_plus_cents integer not null default 60000,
  add column if not exists commission_annual_cents integer not null default 100000,
  add column if not exists bonus_target integer not null default 10,
  add column if not exists bonus_cents integer not null default 200000;

-- churpay.com/onboarding?rep=<code>: first name plus four characters, so it is sayable and not guessable in bulk.
update sales_reps
set referral_code = coalesce(nullif(lower(regexp_replace(split_part(full_name, ' ', 1), '[^a-zA-Z]', '', 'g')), ''), 'rep')
  || '-' || substr(md5(id::text), 1, 4)
where referral_code is null;

create unique index if not exists idx_sales_reps_referral_code
  on sales_reps (lower(referral_code))
  where referral_code is not null;

-- what the applicant's link carried; null when they came on their own
alter table church_onboarding_requests
  add column if not exists sales_rep_code text;

create index if not exists idx_church_onboarding_requests_sales_rep_code
  on church_onboarding_requests (lower(sales_rep_code))
  where sales_rep_code is not null;

create table if not exists sales_commissions (
  id uuid primary key default gen_random_uuid(),
  rep_email text not null,
  church_id uuid not null,                         -- one commission per church, ever
  lead_id uuid,
  plan_code text,                                  -- the subscription plan when it was earned
  kind text not null,                              -- GROWTH_MONTHLY | CHURCH_PLUS_MONTHLY | ANNUAL
  amount_cents integer not null,
  earned_at timestamptz not null,                  -- when the first paid subscription payment cleared
  status text not null default 'EARNED',           -- EARNED | PAID
  paid_at timestamptz,
  paid_by text,
  created_at timestamptz not null default now()
);

create unique index if not exists idx_sales_commissions_church
  on sales_commissions (church_id);

create index if not exists idx_sales_commissions_rep_earned
  on sales_commissions (lower(rep_email), earned_at desc);

-- a month's statement once the owner has paid it: the totals as they were paid, bonus included
create table if not exists sales_commission_statements (
  id uuid primary key default gen_random_uuid(),
  rep_email text not null,
  month date not null,                             -- first day of the month, church time
  churches integer not null default 0,
  commission_cents integer not null default 0,
  bonus_cents integer not null default 0,
  note text,
  paid_at timestamptz not null default now(),
  paid_by text not null
);

create unique index if not exists idx_sales_commission_statements_rep_month
  on sales_commission_statements (lower(rep_email), month);
