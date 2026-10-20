-- Visitors asked to stay in touch (founder 2026-10-19: 'when we register visitors we ask them to consent us to send a
-- follow up' → 'yes build it'). POPIA s69: a WhatsApp that invites someone back is direct marketing, so the consent is
-- kept with the exact words they agreed to, when and on which device; a STOP reply ends it everywhere.
alter table member_message_consent add column if not exists consent_text text;
alter table member_message_consent add column if not exists consent_device text;
alter table member_message_consent add column if not exists opted_out_at timestamptz;
alter table member_message_consent add column if not exists opted_out_source text;

-- the messages that follow a visit: a thank-you the next morning, an invite before the next Sunday
create table if not exists visitor_followups (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  member_pk uuid not null references members(id) on delete cascade,
  kind text not null check (kind in ('THANKS', 'SUNDAY_INVITE')),
  due_at timestamptz not null,
  status text not null default 'PENDING' check (status in ('PENDING', 'SENT', 'SKIPPED', 'CANCELLED')),
  reason text,
  sent_at timestamptz,
  created_at timestamptz not null default now(),
  unique (member_pk, kind)
);
create index if not exists visitor_followups_due on visitor_followups (due_at) where status = 'PENDING';
