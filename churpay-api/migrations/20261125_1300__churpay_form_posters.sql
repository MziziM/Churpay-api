-- A poster on a church form (founder 2026-11-24: "do our forms add posters?" → "add it"). Shown at the top of the
-- form page people open. Kept in its own table so form lists never carry pictures; served by
-- GET /api/public/forms/:id/poster.
create table if not exists churpay_form_posters (
  form_id uuid primary key references churpay_forms(id) on delete cascade,
  church_id uuid not null references churches(id) on delete cascade,
  data_url text not null,
  updated_at timestamptz not null default now()
);
create index if not exists churpay_form_posters_church on churpay_form_posters (church_id);
