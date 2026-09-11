alter table church_expenses add column version integer not null default 1;
create or replace function bump_church_expense_version() returns trigger language plpgsql as $$
begin
  new.version := old.version + 1;
  return new;
end;
$$;
create trigger church_expense_version before update on church_expenses
for each row execute function bump_church_expense_version();
