-- Messages from the owner to every church's admin (founder 2026-10-08, "Build all"): what was sent, to whom, and who
-- opened it (a one-pixel image in the email). Each send is the owner pressing Send; nothing here sends by itself.
create table if not exists owner_broadcasts (
  id uuid primary key default gen_random_uuid(),
  subject text not null,
  body text not null,
  audience jsonb not null default '{}'::jsonb,       -- { plan: 'ALL'|'PAYING'|'STARTER'|..., province: '' }
  status text not null default 'SENDING' check (status in ('SENDING', 'SENT', 'FAILED')),
  recipients integer not null default 0,
  sent integer not null default 0,
  failed integer not null default 0,
  sent_by text,
  created_at timestamptz not null default now(),
  finished_at timestamptz
);

create table if not exists owner_broadcast_recipients (
  id uuid primary key default gen_random_uuid(),
  broadcast_id uuid not null references owner_broadcasts(id) on delete cascade,
  church_id uuid references churches(id) on delete set null,
  email text not null,
  open_token text not null,
  sent_at timestamptz,
  error text,
  opened_at timestamptz,
  created_at timestamptz not null default now()
);
create unique index if not exists owner_broadcast_recipients_token_idx on owner_broadcast_recipients (open_token);
create index if not exists owner_broadcast_recipients_broadcast_idx on owner_broadcast_recipients (broadcast_id);
