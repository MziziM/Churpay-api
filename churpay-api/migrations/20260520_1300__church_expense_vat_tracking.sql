alter table if exists church_expenses
  add column if not exists vat_amount numeric(12,2) not null default 0,
  add column if not exists vat_rate numeric(5,2);

do $$
begin
  if not exists (
    select 1
    from pg_constraint
    where conname = 'church_expenses_vat_amount_nonnegative'
  ) then
    alter table church_expenses
      add constraint church_expenses_vat_amount_nonnegative
      check (vat_amount >= 0);
  end if;
end $$;
