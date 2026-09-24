-- Branches, stage 1 (founder 2026-09-24): every rand carries its branch, so a church with one bank account sees
-- giving and spending per branch. Nothing is rewritten: records from before this carry no branch and count as the
-- main branch. A church with one branch (or none) sees no difference.

-- which branch is the main one (untagged money counts there); the oldest active branch starts as main
alter table church_campuses add column if not exists is_main boolean not null default false;
create unique index if not exists uq_church_campuses_one_main on church_campuses (church_id) where is_main;
update church_campuses c set is_main = true
 where c.id in (
   select distinct on (church_id) id from church_campuses
    where status = 'ACTIVE' and church_id not in (select church_id from church_campuses where is_main)
    order by church_id, created_at, id
 );

alter table payment_intents add column if not exists campus_id uuid references church_campuses(id) on delete set null;
alter table transactions add column if not exists campus_id uuid references church_campuses(id) on delete set null;
alter table church_expenses add column if not exists campus_id uuid references church_campuses(id) on delete set null;
alter table church_income add column if not exists campus_id uuid references church_campuses(id) on delete set null;
alter table church_payroll_employees add column if not exists campus_id uuid references church_campuses(id) on delete set null;
alter table statement_inbox_rows add column if not exists campus_id uuid references church_campuses(id) on delete set null;

create index if not exists idx_transactions_church_campus on transactions (church_id, campus_id);
create index if not exists idx_church_expenses_church_campus on church_expenses (church_id, campus_id);
create index if not exists idx_church_income_church_campus on church_income (church_id, campus_id);

-- A branch id is kept only if it is one of this church's branches.
create or replace function churpay_church_campus_or_null(p_church uuid, p_campus uuid) returns uuid
language sql stable as $$
  select c.id from church_campuses c where c.id = p_campus and c.church_id = p_church
$$;

create or replace function churpay_main_campus(p_church uuid) returns uuid
language sql stable as $$
  select c.id from church_campuses c where c.church_id = p_church and c.is_main limit 1
$$;

-- A gift's branch: what the giver or admin chose (metadata.campusId), else the counted service's branch (kiosk cash),
-- else the ticketed event's branch, else the giver's home branch (recurring gifts, give-on-behalf links), else main.
create or replace function churpay_payment_intent_campus() returns trigger
language plpgsql as $$
declare
  v uuid;
  raw text;
begin
  if new.campus_id is not null then
    new.campus_id := churpay_church_campus_or_null(new.church_id, new.campus_id);
    if new.campus_id is not null then return new; end if;
  end if;
  raw := coalesce(new.metadata ->> 'campusId', '');
  if raw ~* '^[0-9a-f-]{36}$' then v := churpay_church_campus_or_null(new.church_id, raw::uuid); end if;
  if v is null and new.cash_count_id is not null then
    select s.campus_id into v from church_cash_counts cc join church_services s on s.id = cc.service_id where cc.id = new.cash_count_id;
  end if;
  if v is null and coalesce(new.metadata ->> 'eventId', '') ~* '^[0-9a-f-]{36}$' then
    select e.campus_id into v from church_events e where e.id = (new.metadata ->> 'eventId')::uuid and e.church_id = new.church_id;
  end if;
  if v is null and new.recurring_giving_id is not null then
    select p.campus_id into v from recurring_givings r
      join church_member_profiles p on p.member_pk = r.member_id and p.church_id = r.church_id
     where r.id = new.recurring_giving_id limit 1;
  end if;
  if v is null and new.giving_link_id is not null then
    select p.campus_id into v from giving_links g
      join church_member_profiles p on p.member_pk = g.requester_member_id and p.church_id = g.church_id
     where g.id = new.giving_link_id limit 1;
  end if;
  new.campus_id := coalesce(churpay_church_campus_or_null(new.church_id, v), churpay_main_campus(new.church_id));
  return new;
exception when others then
  -- a branch must never stop a gift from being saved
  new.campus_id := null;
  return new;
end $$;

drop trigger if exists trg_payment_intents_campus on payment_intents;
create trigger trg_payment_intents_campus before insert on payment_intents
  for each row execute function churpay_payment_intent_campus();

-- A transaction takes its payment's branch.
create or replace function churpay_transaction_campus() returns trigger
language plpgsql as $$
begin
  new.campus_id := churpay_church_campus_or_null(new.church_id, new.campus_id);
  if new.campus_id is null and new.payment_intent_id is not null then
    select pi.campus_id into new.campus_id from payment_intents pi where pi.id = new.payment_intent_id;
  end if;
  if new.campus_id is null then new.campus_id := churpay_main_campus(new.church_id); end if;
  return new;
exception when others then
  new.campus_id := null;
  return new;
end $$;

drop trigger if exists trg_transactions_campus on transactions;
create trigger trg_transactions_campus before insert on transactions
  for each row execute function churpay_transaction_campus();

-- Expenses, other income and payroll staff: the branch chosen, else the main branch; never another church's branch.
create or replace function churpay_default_campus() returns trigger
language plpgsql as $$
begin
  new.campus_id := coalesce(churpay_church_campus_or_null(new.church_id, new.campus_id), churpay_main_campus(new.church_id));
  return new;
exception when others then
  new.campus_id := null;
  return new;
end $$;

drop trigger if exists trg_church_expenses_campus on church_expenses;
create trigger trg_church_expenses_campus before insert or update of campus_id on church_expenses
  for each row execute function churpay_default_campus();
drop trigger if exists trg_church_income_campus on church_income;
create trigger trg_church_income_campus before insert or update of campus_id on church_income
  for each row execute function churpay_default_campus();
drop trigger if exists trg_church_payroll_employees_campus on church_payroll_employees;
create trigger trg_church_payroll_employees_campus before insert or update of campus_id on church_payroll_employees
  for each row execute function churpay_default_campus();
