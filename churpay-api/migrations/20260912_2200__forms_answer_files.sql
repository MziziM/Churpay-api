-- Churpay Forms: files uploaded as answers (one row per uploaded file, referenced from submission answers).

create table if not exists churpay_form_files (
  id uuid primary key default gen_random_uuid(),
  submission_id uuid not null references churpay_form_submissions(id) on delete cascade,
  field_name text not null,
  filename text not null,
  mime text not null,
  bytes integer not null default 0,
  content bytea not null,
  created_at timestamptz not null default now()
);

create index if not exists idx_churpay_form_files_submission
  on churpay_form_files (submission_id, created_at);
