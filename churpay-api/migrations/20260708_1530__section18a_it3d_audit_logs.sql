create table if not exists church_it3d_audit_logs (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  action text not null,
  donor_key text,
  certificate_id uuid references church_tax_certificates(id) on delete set null,
  tax_year integer,
  actor_id uuid references members(id) on delete set null,
  before_data jsonb,
  after_data jsonb,
  metadata jsonb not null default '{}'::jsonb,
  created_at timestamptz not null default now(),
  constraint church_it3d_audit_logs_action_check check (
    action in (
      'DONOR_TAX_PROFILE_UPDATE',
      'EXPORT_BLOCKED',
      'EXPORT_CSV',
      'EXPORT_REVIEW_CSV',
      'EXPORT_BRS_PSV'
    )
  )
);

create index if not exists idx_church_it3d_audit_logs_church_created
  on church_it3d_audit_logs (church_id, created_at desc);

create index if not exists idx_church_it3d_audit_logs_donor_created
  on church_it3d_audit_logs (church_id, donor_key, created_at desc)
  where donor_key is not null;

create index if not exists idx_church_it3d_audit_logs_tax_year_created
  on church_it3d_audit_logs (church_id, tax_year, created_at desc)
  where tax_year is not null;
