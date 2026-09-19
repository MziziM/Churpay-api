-- Field notes and the morning digest for the sales pipeline.
--
-- A visit is worth more than a line of text: a rep can attach a photo of the church or the notice board, a voice
-- note recorded in the car park, and where they were. Files live in the database like onboarding documents do.
alter table sales_activities
  add column if not exists lat double precision,
  add column if not exists lng double precision,
  add column if not exists place text;                  -- "Tembisa, Ekurhuleni" or whatever the phone knew

create table if not exists sales_activity_files (
  id uuid primary key default gen_random_uuid(),
  activity_id uuid not null references sales_activities (id) on delete cascade,
  kind text not null,                                   -- PHOTO | VOICE
  filename text,
  mime text not null,
  bytes bytea not null,
  size_bytes integer not null,
  created_at timestamptz not null default now()
);

create index if not exists idx_sales_activity_files_activity
  on sales_activity_files (activity_id, created_at);

-- Every morning each rep (and the owner) gets one email: what is due today, what is overdue, what arrived. One row
-- per person per day so a worker restart never sends it twice.
alter table sales_reps
  add column if not exists digest_enabled boolean not null default true;

create table if not exists sales_digest_log (
  id uuid primary key default gen_random_uuid(),
  recipient_email text not null,
  digest_date date not null,
  items integer not null default 0,
  sent_at timestamptz not null default now()
);

create unique index if not exists idx_sales_digest_log_recipient_day
  on sales_digest_log (lower(recipient_email), digest_date);
