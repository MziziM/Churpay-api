alter table if exists church_prayer_requests
  add column if not exists pastoral_reply text,
  add column if not exists pastoral_replied_by uuid references members(id) on delete set null,
  add column if not exists pastoral_replied_at timestamptz;

alter table if exists church_apologies
  add column if not exists pastoral_reply text,
  add column if not exists pastoral_replied_by uuid references members(id) on delete set null,
  add column if not exists pastoral_replied_at timestamptz;
