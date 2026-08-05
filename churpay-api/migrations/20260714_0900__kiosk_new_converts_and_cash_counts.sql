alter table if exists members
  add column if not exists counter_pin_hash text;

drop index if exists idx_church_children_checkins_pickup_token_unique;

create index if not exists idx_church_children_checkins_pickup_token
  on church_children_checkins (church_id, pickup_token)
  where pickup_token is not null;

alter table if exists church_followups
  drop constraint if exists church_followups_type_valid;

alter table if exists church_followups
  add constraint church_followups_type_valid
  check (followup_type in ('VISITOR_CALL', 'NEW_CONVERTS', 'PRAYER', 'COUNSELING', 'CARE', 'GENERAL'));

create table if not exists church_cash_counts (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  service_id uuid not null references church_services(id) on delete restrict,
  recorder_member_id uuid not null references members(id) on delete restrict,
  witness_member_id uuid not null references members(id) on delete restrict,
  device_member_id uuid references members(id) on delete set null,
  device_label text,
  status text not null default 'PENDING',
  submitted_at timestamptz not null default now(),
  confirmed_by uuid references members(id) on delete set null,
  confirmed_at timestamptz,
  rejected_by uuid references members(id) on delete set null,
  rejected_at timestamptz,
  rejection_note text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint church_cash_counts_people_different check (recorder_member_id <> witness_member_id),
  constraint church_cash_counts_status_valid check (status in ('PENDING', 'CONFIRMED', 'REJECTED'))
);

create index if not exists idx_church_cash_counts_church_service
  on church_cash_counts (church_id, service_id, submitted_at desc);

create table if not exists church_cash_count_entries (
  id uuid primary key default gen_random_uuid(),
  cash_count_id uuid not null references church_cash_counts(id) on delete cascade,
  church_id uuid not null references churches(id) on delete cascade,
  fund_id uuid not null references funds(id) on delete restrict,
  amount_cents bigint not null,
  payment_intent_id uuid references payment_intents(id) on delete set null,
  created_at timestamptz not null default now(),
  constraint church_cash_count_entries_amount_positive check (amount_cents > 0),
  constraint church_cash_count_entries_unique_fund unique (cash_count_id, fund_id)
);

create index if not exists idx_church_cash_count_entries_count
  on church_cash_count_entries (cash_count_id, created_at asc);

alter table if exists payment_intents
  add column if not exists cash_count_id uuid references church_cash_counts(id) on delete set null;

create index if not exists idx_payment_intents_cash_count
  on payment_intents (cash_count_id)
  where cash_count_id is not null;
