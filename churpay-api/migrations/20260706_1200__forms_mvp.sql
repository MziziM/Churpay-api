-- Churpay Forms MVP: church forms, standalone organizer forms, and public submissions.

create extension if not exists pgcrypto;

create table if not exists churpay_form_organizers (
  id uuid primary key default gen_random_uuid(),
  slug text not null,
  name text not null,
  organization_type text not null default 'MINISTRY',
  contact_name text not null,
  contact_email text,
  contact_phone text,
  country text not null default 'South Africa',
  city text,
  status text not null default 'REQUESTED',
  bank_name text,
  bank_account_name text,
  bank_account_last4 text,
  verification_notes text,
  metadata jsonb not null default '{}'::jsonb,
  approved_at timestamptz,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint churpay_form_organizers_status_valid
    check (status in ('REQUESTED', 'APPROVED', 'PAUSED', 'REJECTED')),
  constraint churpay_form_organizers_slug_format
    check (slug ~ '^[a-z0-9]+(?:-[a-z0-9]+)*$')
);

create unique index if not exists uq_churpay_form_organizers_slug
  on churpay_form_organizers (slug);

create index if not exists idx_churpay_form_organizers_status
  on churpay_form_organizers (status, created_at desc);

create table if not exists churpay_forms (
  id uuid primary key default gen_random_uuid(),
  church_id uuid references churches(id) on delete cascade,
  organizer_id uuid references churpay_form_organizers(id) on delete cascade,
  owner_type text not null,
  slug text not null,
  title text not null,
  description text,
  form_type text not null default 'REGISTRATION',
  status text not null default 'DRAFT',
  visibility text not null default 'PUBLIC',
  currency text not null default 'ZAR',
  amount numeric(12,2),
  deposit_percent numeric(5,2),
  payment_mode text not null default 'NONE',
  require_payment_proof boolean not null default false,
  fields jsonb not null default '[]'::jsonb,
  settings jsonb not null default '{}'::jsonb,
  starts_at timestamptz,
  ends_at timestamptz,
  created_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint churpay_forms_owner_type_valid
    check (owner_type in ('CHURCH', 'ORGANIZER')),
  constraint churpay_forms_owner_check
    check (
      (owner_type = 'CHURCH' and church_id is not null and organizer_id is null)
      or
      (owner_type = 'ORGANIZER' and organizer_id is not null and church_id is null)
    ),
  constraint churpay_forms_status_valid
    check (status in ('DRAFT', 'PUBLISHED', 'PAUSED', 'ARCHIVED')),
  constraint churpay_forms_visibility_valid
    check (visibility in ('PUBLIC', 'PRIVATE')),
  constraint churpay_forms_payment_mode_valid
    check (payment_mode in ('NONE', 'PAYSTACK', 'POP', 'MANUAL', 'DEPOSIT')),
  constraint churpay_forms_slug_format
    check (slug ~ '^[a-z0-9]+(?:-[a-z0-9]+)*$'),
  constraint churpay_forms_amount_nonnegative
    check (amount is null or amount >= 0),
  constraint churpay_forms_deposit_percent_range
    check (deposit_percent is null or (deposit_percent >= 0 and deposit_percent <= 100))
);

create unique index if not exists uq_churpay_forms_church_slug
  on churpay_forms (church_id, slug)
  where church_id is not null;

create unique index if not exists uq_churpay_forms_organizer_slug
  on churpay_forms (organizer_id, slug)
  where organizer_id is not null;

create index if not exists idx_churpay_forms_church_status
  on churpay_forms (church_id, status, created_at desc)
  where church_id is not null;

create index if not exists idx_churpay_forms_organizer_status
  on churpay_forms (organizer_id, status, created_at desc)
  where organizer_id is not null;

create table if not exists churpay_form_submissions (
  id uuid primary key default gen_random_uuid(),
  form_id uuid not null references churpay_forms(id) on delete cascade,
  full_name text not null,
  email text,
  phone text,
  status text not null default 'SUBMITTED',
  answers jsonb not null default '{}'::jsonb,
  currency text not null default 'ZAR',
  amount numeric(12,2),
  payment_status text not null default 'NOT_REQUIRED',
  payment_method text,
  proof_file_name text,
  proof_url text,
  receipt_reference text not null,
  metadata jsonb not null default '{}'::jsonb,
  reviewed_at timestamptz,
  reviewed_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint churpay_form_submissions_status_valid
    check (status in ('SUBMITTED', 'PAYMENT_REVIEW', 'CONFIRMED', 'REJECTED', 'CANCELLED')),
  constraint churpay_form_submissions_payment_status_valid
    check (payment_status in ('NOT_REQUIRED', 'PENDING', 'PROOF_UPLOADED', 'PAID', 'FAILED', 'REFUNDED')),
  constraint churpay_form_submissions_amount_nonnegative
    check (amount is null or amount >= 0)
);

create unique index if not exists uq_churpay_form_submissions_reference
  on churpay_form_submissions (receipt_reference);

create index if not exists idx_churpay_form_submissions_form_created
  on churpay_form_submissions (form_id, created_at desc);

create index if not exists idx_churpay_form_submissions_payment_status
  on churpay_form_submissions (payment_status, created_at desc);
