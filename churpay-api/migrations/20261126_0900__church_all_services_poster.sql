-- One poster that runs on every service (founder 2026-11-26: "allow picture to run for all services unless the
-- church wants to change it"). A service with its own poster (church_service_posters) shows its own; every other
-- service shows this one, until the church changes or removes it. One per church, kept out of the church row so the
-- church lists never carry a picture; served by GET /api/public/church-life/churches/:churchId/services-poster.
create table if not exists church_all_services_posters (
  church_id uuid primary key references churches(id) on delete cascade,
  data_url text not null,
  updated_by uuid,
  updated_at timestamptz not null default now()
);
