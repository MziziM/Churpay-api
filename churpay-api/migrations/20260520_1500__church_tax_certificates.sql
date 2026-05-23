create table if not exists church_tax_certificates (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  tax_year integer not null,
  donor_key text not null,
  donor_name text,
  donor_email text,
  donor_phone text,
  total_amount numeric(14,2) not null default 0,
  giving_count integer not null default 0,
  period_start date not null,
  period_end date not null,
  certificate_sequence integer not null,
  certificate_number text not null,
  status text not null default 'ISSUED',
  issued_by uuid references members(id) on delete set null,
  issued_at timestamptz not null default now(),
  voided_by uuid references members(id) on delete set null,
  voided_at timestamptz,
  void_reason text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint church_tax_certificates_status_check check (status in ('ISSUED','VOIDED')),
  constraint church_tax_certificates_total_nonnegative check (total_amount >= 0),
  constraint church_tax_certificates_count_nonnegative check (giving_count >= 0),
  constraint church_tax_certificates_unique_donor_year unique (church_id, tax_year, donor_key),
  constraint church_tax_certificates_unique_number unique (church_id, certificate_number)
);

create index if not exists idx_church_tax_certificates_church_year
  on church_tax_certificates (church_id, tax_year, issued_at desc);
