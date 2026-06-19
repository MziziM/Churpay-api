-- Bank statement reconciliation state and links.

do $$
begin
  if to_regclass('public.transactions') is not null then
    alter table transactions
      add column if not exists reconciliation_status text not null default 'UNCLEARED',
      add column if not exists cleared_at timestamptz,
      add column if not exists cleared_by uuid,
      add column if not exists bank_account_id uuid,
      add column if not exists statement_import_row_id uuid;

    if to_regclass('public.members') is not null and not exists (select 1 from pg_constraint where conname = 'transactions_cleared_by_fkey') then
      alter table transactions add constraint transactions_cleared_by_fkey foreign key (cleared_by) references members(id) on delete set null;
    end if;
    if to_regclass('public.church_bank_accounts') is not null and not exists (select 1 from pg_constraint where conname = 'transactions_bank_account_id_fkey') then
      alter table transactions add constraint transactions_bank_account_id_fkey foreign key (bank_account_id) references church_bank_accounts(id) on delete set null;
    end if;
    if to_regclass('public.statement_import_rows') is not null and not exists (select 1 from pg_constraint where conname = 'transactions_statement_import_row_id_fkey') then
      alter table transactions add constraint transactions_statement_import_row_id_fkey foreign key (statement_import_row_id) references statement_import_rows(id) on delete set null;
    end if;
    if not exists (select 1 from pg_constraint where conname = 'transactions_reconciliation_status_check') then
      alter table transactions add constraint transactions_reconciliation_status_check check (reconciliation_status in ('UNCLEARED','MATCH_PENDING','CLEARED'));
    end if;
    execute 'create index if not exists idx_transactions_reconciliation_status on transactions(church_id, reconciliation_status, created_at desc)';
    execute 'create index if not exists idx_transactions_statement_import_row on transactions(statement_import_row_id)';
  end if;

  if to_regclass('public.church_expenses') is not null then
    alter table church_expenses
      add column if not exists reconciliation_status text not null default 'UNCLEARED',
      add column if not exists cleared_at timestamptz,
      add column if not exists cleared_by uuid,
      add column if not exists bank_account_id uuid,
      add column if not exists statement_import_row_id uuid;

    if to_regclass('public.members') is not null and not exists (select 1 from pg_constraint where conname = 'church_expenses_cleared_by_fkey') then
      alter table church_expenses add constraint church_expenses_cleared_by_fkey foreign key (cleared_by) references members(id) on delete set null;
    end if;
    if to_regclass('public.church_bank_accounts') is not null and not exists (select 1 from pg_constraint where conname = 'church_expenses_bank_account_id_fkey') then
      alter table church_expenses add constraint church_expenses_bank_account_id_fkey foreign key (bank_account_id) references church_bank_accounts(id) on delete set null;
    end if;
    if to_regclass('public.statement_import_rows') is not null and not exists (select 1 from pg_constraint where conname = 'church_expenses_statement_import_row_id_fkey') then
      alter table church_expenses add constraint church_expenses_statement_import_row_id_fkey foreign key (statement_import_row_id) references statement_import_rows(id) on delete set null;
    end if;
    if not exists (select 1 from pg_constraint where conname = 'church_expenses_reconciliation_status_check') then
      alter table church_expenses add constraint church_expenses_reconciliation_status_check check (reconciliation_status in ('UNCLEARED','MATCH_PENDING','CLEARED'));
    end if;
    execute 'create index if not exists idx_church_expenses_reconciliation_status on church_expenses(church_id, reconciliation_status, expense_date desc)';
    execute 'create index if not exists idx_church_expenses_statement_import_row on church_expenses(statement_import_row_id)';
  end if;

  if to_regclass('public.statement_import_rows') is not null then
    alter table statement_import_rows
      add column if not exists matched_transaction_id uuid,
      add column if not exists matched_expense_id uuid,
      add column if not exists matched_cash_deposit_id uuid,
      add column if not exists bank_account_id uuid,
      add column if not exists statement_balance numeric(14,2),
      add column if not exists books_balance numeric(14,2),
      add column if not exists variance numeric(14,2);

    alter table statement_import_rows drop constraint if exists statement_import_rows_status_check;
    alter table statement_import_rows add constraint statement_import_rows_status_check
      check (import_status in ('POSTED','SKIPPED','DUPLICATE','MATCH_PENDING','CLEARED'));

    if to_regclass('public.transactions') is not null and not exists (select 1 from pg_constraint where conname = 'statement_import_rows_matched_transaction_id_fkey') then
      alter table statement_import_rows add constraint statement_import_rows_matched_transaction_id_fkey foreign key (matched_transaction_id) references transactions(id) on delete set null;
    end if;
    if to_regclass('public.church_expenses') is not null and not exists (select 1 from pg_constraint where conname = 'statement_import_rows_matched_expense_id_fkey') then
      alter table statement_import_rows add constraint statement_import_rows_matched_expense_id_fkey foreign key (matched_expense_id) references church_expenses(id) on delete set null;
    end if;
    if to_regclass('public.cash_deposits') is not null and not exists (select 1 from pg_constraint where conname = 'statement_import_rows_matched_cash_deposit_id_fkey') then
      alter table statement_import_rows add constraint statement_import_rows_matched_cash_deposit_id_fkey foreign key (matched_cash_deposit_id) references cash_deposits(id) on delete set null;
    end if;
    if to_regclass('public.church_bank_accounts') is not null and not exists (select 1 from pg_constraint where conname = 'statement_import_rows_bank_account_id_fkey') then
      alter table statement_import_rows add constraint statement_import_rows_bank_account_id_fkey foreign key (bank_account_id) references church_bank_accounts(id) on delete set null;
    end if;
    execute 'create index if not exists idx_statement_import_rows_match_pending on statement_import_rows(church_id, import_status, statement_date desc)';
  end if;

  if to_regclass('public.cash_deposits') is not null then
    alter table cash_deposits
      add column if not exists statement_import_row_id uuid,
      add column if not exists bank_account_id uuid;

    if to_regclass('public.statement_import_rows') is not null and not exists (select 1 from pg_constraint where conname = 'cash_deposits_statement_import_row_id_fkey') then
      alter table cash_deposits add constraint cash_deposits_statement_import_row_id_fkey foreign key (statement_import_row_id) references statement_import_rows(id) on delete set null;
    end if;
    if to_regclass('public.church_bank_accounts') is not null and not exists (select 1 from pg_constraint where conname = 'cash_deposits_bank_account_id_fkey') then
      alter table cash_deposits add constraint cash_deposits_bank_account_id_fkey foreign key (bank_account_id) references church_bank_accounts(id) on delete set null;
    end if;
    execute 'create index if not exists idx_cash_deposits_statement_import_row on cash_deposits(statement_import_row_id)';
  end if;
end
$$;
