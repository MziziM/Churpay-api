-- Found: churches waiting to be checked before they join the pipeline (founder 2026-10-17: 'can we use screen shots to
-- get church information from facebook … keep them in tab for sales rep to get them to move them to pipeline' →
-- 'build it this way, with all three sources going into Found'). Screenshots of Facebook pages (read by CHUR AI's
-- model), Google Maps search results and pasted Facebook links all land here; a rep checks each one, then moves it to
-- the pipeline or clears it.
create table if not exists sales_found (
  id uuid primary key default gen_random_uuid(),
  source text not null check (source in ('SCREENSHOT', 'GOOGLE', 'FACEBOOK_LINK', 'FACEBOOK')),
  status text not null default 'WAITING' check (status in ('READING', 'WAITING', 'FAILED', 'MOVED', 'DISMISSED')),
  church_name text,
  phone text,
  email text,
  area text,
  link text,
  website text,
  rating numeric(3,1),
  ratings int,
  read_note text,                 -- what the screenshot reader could not be sure of
  screenshot bytea,
  screenshot_mime text,
  owner_email text,               -- the rep who will get it in the pipeline
  created_by text not null,
  lead_id uuid references sales_leads(id) on delete set null,
  dismissed_reason text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  done_at timestamptz
);
create index if not exists sales_found_waiting on sales_found (status, created_at desc);
create index if not exists sales_found_owner on sales_found (lower(owner_email), status);
