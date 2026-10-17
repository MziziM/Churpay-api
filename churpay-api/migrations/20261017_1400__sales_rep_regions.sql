-- The regions each rep services (founder 2026-10-17: 'yes build regions'): a list of {province, city} where a null city
-- means the whole province. New website sign-ups, demo bookings and app enquiries in a rep's region go to that rep.
alter table sales_reps add column if not exists regions jsonb not null default '[]'::jsonb;
