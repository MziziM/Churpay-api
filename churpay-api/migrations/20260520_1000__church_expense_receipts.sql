create table if not exists church_expense_receipts (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  expense_id uuid not null references church_expenses(id) on delete cascade,
  filename text not null,
  mime_type text not null,
  document bytea not null,
  uploaded_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now()
);

create index if not exists idx_church_expense_receipts_church_expense
  on church_expense_receipts (church_id, expense_id, created_at desc);

create index if not exists idx_church_expense_receipts_church_created
  on church_expense_receipts (church_id, created_at desc);
