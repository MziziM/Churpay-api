-- ChurPay Growth: Children's Church check-in/check-out tracking.

create extension if not exists pgcrypto;

create table if not exists church_children_checkins (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  service_id uuid not null references church_services(id) on delete cascade,
  household_child_id uuid not null references church_household_children(id) on delete cascade,

  parent_member_pk uuid not null references members(id) on delete cascade,
  parent_member_id text,
  parent_name text,
  parent_phone text,
  parent_email text,

  child_name text not null,

  checkin_method text not null default 'TEACHER',
  checked_in_at timestamptz not null default now(),
  checked_in_by_member_pk uuid references members(id) on delete set null,
  checked_in_by_role text,
  checkin_notes text,

  checked_out_at timestamptz,
  checkout_method text,
  checked_out_by_member_pk uuid references members(id) on delete set null,
  checked_out_by_role text,
  checkout_notes text,

  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),

  constraint church_children_checkins_checkin_method_valid check (
    upper(coalesce(checkin_method, 'TEACHER')) in ('TEACHER', 'QR', 'USHER', 'KIOSK', 'MANUAL')
  ),
  constraint church_children_checkins_checkout_method_valid check (
    checkout_method is null
    or upper(checkout_method) in ('PARENT', 'TEACHER', 'USHER', 'KIOSK', 'MANUAL')
  ),
  constraint church_children_checkins_checkout_after_checkin check (
    checked_out_at is null or checked_out_at >= checked_in_at
  )
);

create index if not exists idx_church_children_checkins_service
  on church_children_checkins (church_id, service_id, checked_in_at desc);

create index if not exists idx_church_children_checkins_parent
  on church_children_checkins (church_id, parent_member_pk, checked_out_at, checked_in_at desc);

create index if not exists idx_church_children_checkins_open
  on church_children_checkins (church_id, service_id, household_child_id)
  where checked_out_at is null;

create unique index if not exists idx_church_children_checkins_open_unique
  on church_children_checkins (church_id, service_id, household_child_id)
  where checked_out_at is null;
