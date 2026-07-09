-- Churpay Forms review and proof-of-payment storage.

alter table if exists churpay_form_submissions
  add column if not exists proof_document bytea,
  add column if not exists proof_mime text,
  add column if not exists review_note text,
  add column if not exists confirmed_at timestamptz;

create index if not exists idx_churpay_form_submissions_review_queue
  on churpay_form_submissions (status, payment_status, created_at desc);
