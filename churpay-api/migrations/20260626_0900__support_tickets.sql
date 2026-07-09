create extension if not exists pgcrypto;

create table if not exists support_tickets (
  id uuid primary key default gen_random_uuid(),
  church_id uuid references churches(id) on delete set null,
  subject text not null,
  body text not null default '',
  status text not null default 'OPEN'
    check (status in ('OPEN', 'PENDING', 'RESOLVED', 'CLOSED')),
  priority text not null default 'NORMAL'
    check (priority in ('LOW', 'NORMAL', 'HIGH', 'URGENT')),
  assignee_email text,
  created_by text,
  source text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

create index if not exists idx_support_tickets_status_updated
  on support_tickets (status, updated_at desc);

create index if not exists idx_support_tickets_church_updated
  on support_tickets (church_id, updated_at desc);

create index if not exists idx_support_tickets_assignee_updated
  on support_tickets (lower(coalesce(assignee_email, '')), updated_at desc);
