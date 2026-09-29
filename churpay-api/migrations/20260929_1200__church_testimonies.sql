-- Founder 2026-09-29: members send their church a testimony from Serve in the app, choose a Sunday to share it (a
-- Sunday already taken shows as taken), and the church approves or declines. An approved one with a service joins that
-- service's running order.
create table if not exists church_testimonies (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  member_pk uuid not null references members(id) on delete cascade,
  title text not null,
  story text not null,
  service_id uuid references church_services(id) on delete set null,
  status text not null default 'PENDING' check (status in ('PENDING', 'APPROVED', 'DECLINED', 'WITHDRAWN')),
  decline_reason text,
  reviewed_by uuid references members(id) on delete set null,
  reviewed_at timestamptz,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);
create index if not exists idx_church_testimonies_church on church_testimonies (church_id, status, created_at desc);
create index if not exists idx_church_testimonies_member on church_testimonies (member_pk, created_at desc);
-- One testimony per service: a pending request holds the date until it is approved or declined.
create unique index if not exists uq_church_testimonies_service on church_testimonies (service_id)
  where service_id is not null and status in ('PENDING', 'APPROVED');
