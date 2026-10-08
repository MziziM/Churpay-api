-- Owner portal gaps (founder 2026-10-08: "check the whole owner portal if there's any gaps" → "build accordingly"):
-- 1. the financial year end, from which the dates of the annual financial statements, the tax return and both
--    provisional tax payments follow; 2. provisional tax (IRP6) lines; 3. a POPIA data incident register anyone on the
--    team can report into; 4. travel claimed by the kilometre at a rate the owner sets.

alter table company_identity add column if not exists year_end text check (year_end is null or year_end ~ '^(0[1-9]|1[0-2])-(0[1-9]|[12][0-9]|3[01])$');

alter table company_record_items add column if not exists key text;
create unique index if not exists company_record_items_key_idx on company_record_items (key) where key is not null;
update company_record_items set key = 'ITR14' where key is null and title = 'Company tax return (ITR14)';
insert into company_record_items (key, section, title, detail, why, status, deadline_kind, sort)
select * from (values
  ('IRP6_1', 'RECORD', 'Provisional tax (IRP6): first payment', 'Due at the end of the sixth month of the financial year', 'A company pays its tax ahead, in two payments a year', 'TODO', 'SARS', 41),
  ('IRP6_2', 'RECORD', 'Provisional tax (IRP6): second payment', 'Due on the last day of the financial year', 'The second of the two payments ahead', 'TODO', 'SARS', 42),
  ('AFS', 'RECORD', 'Annual financial statements', 'Within six months after the financial year ends, compiled or independently reviewed by an accountant', 'The Companies Act requires them; SARS, banks and investors ask for them', 'TODO', 'OTHER', 45)
) as v(key, section, title, detail, why, status, deadline_kind, sort)
where not exists (select 1 from company_record_items i where i.key = v.key);

create table if not exists company_incidents (
  id uuid primary key default gen_random_uuid(),
  title text not null,
  happened_on date,
  found_on date not null default current_date,
  what_happened text,
  data_affected text,                                  -- names, phone numbers, giving records, bank details…
  people_affected integer,
  reported_by text,
  regulator_told_on date,                              -- Information Regulator notified (POPIA s22)
  people_told_on date,                                 -- the people affected told
  actions text,                                        -- what was done to stop it and prevent it again
  status text not null default 'OPEN' check (status in ('OPEN', 'CLOSED')),
  closed_at timestamptz,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

alter table team_expense_claims add column if not exists km numeric(8,1) check (km is null or km > 0);
alter table team_expense_claims add column if not exists km_rate_cents integer;
alter table team_pay_settings add column if not exists km_rate_cents integer not null default 476 check (km_rate_cents between 1 and 10000);
