alter table church_expenses
  add column prepared_by uuid references members(id) on delete set null;

-- Preserve the most recent recorded preparer, rather than the last approver or
-- rejector. Missing historical update audits cannot be reconstructed here.
update church_expenses e
set prepared_by = coalesce(
  (select a.actor_id from church_expense_audit_logs a
   where a.expense_id=e.id and a.church_id=e.church_id and a.action='UPDATE'
     and a.actor_id is not null
   order by a.created_at desc, a.id desc limit 1),
  e.created_by
);

create or replace function track_church_expense_preparer() returns trigger language plpgsql as $$
begin
  if TG_OP = 'INSERT' then
    new.prepared_by := new.created_by;
  elsif row(new.amount,new.vat_amount,new.vat_rate,new.category,new.payee,
            new.description,new.reference,new.source,new.expense_date,new.notes)
        is distinct from
        row(old.amount,old.vat_amount,old.vat_rate,old.category,old.payee,
            old.description,old.reference,old.source,old.expense_date,old.notes) then
    new.prepared_by := coalesce(new.updated_by, old.prepared_by, new.created_by);
  else
    new.prepared_by := old.prepared_by;
  end if;
  return new;
end;
$$;

create trigger church_expense_preparer before insert or update on church_expenses
for each row execute function track_church_expense_preparer();
