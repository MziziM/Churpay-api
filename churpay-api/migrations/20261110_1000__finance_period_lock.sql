-- Finance gaps, step 1 (founder 2026-11-10, gap list against Sage): close the books up to a date, and the
-- accountant's own account codes for the journal export. src/finance-close.js, src/routes.finance-close.js.

create table if not exists church_finance_period_locks (
  church_id uuid primary key references churches(id) on delete cascade,
  locked_until date not null,
  note text,
  locked_by uuid references members(id) on delete set null,
  locked_at timestamptz not null default now()
);

create table if not exists church_finance_period_lock_events (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  action text not null check (action in ('LOCK', 'OPEN')),
  locked_until date,
  previous_until date,
  reason text,
  actor_id uuid references members(id) on delete set null,
  created_at timestamptz not null default now()
);
create index if not exists idx_church_finance_period_lock_events_church
  on church_finance_period_lock_events (church_id, created_at desc);

create table if not exists church_finance_account_codes (
  church_id uuid not null references churches(id) on delete cascade,
  churpay_code text not null,
  their_code text not null,
  their_name text,
  updated_by uuid references members(id) on delete set null,
  updated_at timestamptz not null default now(),
  primary key (church_id, churpay_code)
);

-- The closing date for a church, or null when nothing is closed.
create or replace function church_finance_locked_until(p_church uuid) returns date
language sql stable as $$
  select locked_until from church_finance_period_locks where church_id = p_church
$$;

-- Expenses and other income: nothing dated on or before the closing date may be added, changed or removed.
-- Matching to the bank (reconciliation columns), notes and receipts may still change; the money may not.
create or replace function church_finance_lock_guard() returns trigger
language plpgsql as $$
declare
  date_col text := TG_ARGV[0];
  money_cols text[] := TG_ARGV[1]::text[];
  church uuid;
  until date;
  old_d date;
  new_d date;
  col text;
  changed boolean := false;
begin
  church := coalesce((to_jsonb(NEW) ->> 'church_id')::uuid, (to_jsonb(OLD) ->> 'church_id')::uuid);
  until := church_finance_locked_until(church);
  if until is null then
    return coalesce(NEW, OLD);
  end if;
  if TG_OP in ('UPDATE', 'DELETE') then old_d := (to_jsonb(OLD) ->> date_col)::date; end if;
  if TG_OP in ('UPDATE', 'INSERT') then new_d := (to_jsonb(NEW) ->> date_col)::date; end if;
  if TG_OP = 'UPDATE' then
    if old_d is distinct from new_d then
      changed := true;
    else
      foreach col in array money_cols loop
        if (to_jsonb(OLD) -> col) is distinct from (to_jsonb(NEW) -> col) then changed := true; end if;
      end loop;
    end if;
    if not changed then return NEW; end if;
  end if;
  if (old_d is not null and old_d <= until) or (new_d is not null and new_d <= until) then
    raise exception '[period-locked] The books are closed up to %. Open them again under Finance › Reports › Close and export before changing anything dated on or before that day.', to_char(until, 'DD Mon YYYY')
      using errcode = 'CPL01';
  end if;
  return coalesce(NEW, OLD);
end;
$$;

drop trigger if exists trg_church_expenses_period_lock on church_expenses;
create trigger trg_church_expenses_period_lock
  before insert or update or delete on church_expenses
  for each row execute function church_finance_lock_guard(
    'expense_date', '{amount,category,status,fund_id,campus_id,vat_amount,vat_rate,payee,approval_status}');

drop trigger if exists trg_church_income_period_lock on church_income;
create trigger trg_church_income_period_lock
  before insert or update or delete on church_income
  for each row execute function church_finance_lock_guard(
    'income_date', '{amount,category,status,fund_id,campus_id,payer}');

-- Pay runs count once approved: a draft may still be worked on, an approved or paid run in a closed period may not.
create or replace function church_payroll_lock_guard() returns trigger
language plpgsql as $$
declare
  until date;
  counts boolean;
begin
  until := church_finance_locked_until(coalesce(NEW.church_id, OLD.church_id));
  if until is null then return coalesce(NEW, OLD); end if;
  counts := (TG_OP <> 'INSERT' and OLD.status in ('APPROVED', 'PAID') and OLD.pay_date <= until)
         or (TG_OP <> 'DELETE' and NEW.status in ('APPROVED', 'PAID') and NEW.pay_date <= until);
  if TG_OP = 'UPDATE' and counts
     and OLD.status = NEW.status and OLD.pay_date = NEW.pay_date
     and OLD.gross_total = NEW.gross_total and OLD.deduction_total = NEW.deduction_total and OLD.net_total = NEW.net_total then
    return NEW;
  end if;
  if counts then
    raise exception '[period-locked] The books are closed up to %. Open them again under Finance › Reports › Close and export before changing a pay run paid on or before that day.', to_char(until, 'DD Mon YYYY')
      using errcode = 'CPL01';
  end if;
  return coalesce(NEW, OLD);
end;
$$;

drop trigger if exists trg_church_payroll_runs_period_lock on church_payroll_runs;
create trigger trg_church_payroll_runs_period_lock
  before insert or update or delete on church_payroll_runs
  for each row execute function church_payroll_lock_guard();
