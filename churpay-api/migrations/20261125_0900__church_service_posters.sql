-- A poster on a service (founder 2026-11-24, on the members' calendar: "if you add posters?" → "build it with
-- services too"). Events and calendar activities already carry one. Kept in its own table, like an activity's photo,
-- so the service lists never carry pictures; served by GET /api/public/church-life/services/:id/poster.
create table if not exists church_service_posters (
  service_id uuid primary key references church_services(id) on delete cascade,
  church_id uuid not null references churches(id) on delete cascade,
  data_url text not null,
  updated_at timestamptz not null default now()
);
create index if not exists church_service_posters_church on church_service_posters (church_id);
