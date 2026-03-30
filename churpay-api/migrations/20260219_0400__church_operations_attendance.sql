-- ChurPay Growth: track church attendance snapshots for service operations.

create table if not exists church_attendance_records (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  service_date date not null,
  total_attendance integer not null default 0,
  adults_count integer not null default 0,
  youth_count integer not null default 0,
  children_count integer not null default 0,
  first_time_guests integer not null default 0,
  notes text,
  created_by uuid references members(id) on delete set null,
  updated_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint church_attendance_records_counts_nonnegative check (
    total_attendance >= 0
    and adults_count >= 0
    and youth_count >= 0
    and children_count >= 0
    and first_time_guests >= 0
  ),
  constraint church_attendance_records_breakdown_within_total check (
    adults_count + youth_count + children_count <= total_attendance
  ),
  constraint church_attendance_records_unique_service_date unique (church_id, service_date)
);

create index if not exists idx_church_attendance_records_church_date
  on church_attendance_records (church_id, service_date desc);
