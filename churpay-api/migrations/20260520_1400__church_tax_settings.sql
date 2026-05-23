create table if not exists church_tax_settings (
  church_id uuid primary key references churches(id) on delete cascade,
  section18a_enabled boolean not null default false,
  legal_name text,
  pbo_number text,
  tax_reference text,
  registered_address text,
  receipt_prefix text,
  signatory_name text,
  signatory_title text,
  notes text,
  created_by uuid references members(id) on delete set null,
  updated_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

create index if not exists idx_church_tax_settings_section18a
  on church_tax_settings (section18a_enabled, updated_at desc);
