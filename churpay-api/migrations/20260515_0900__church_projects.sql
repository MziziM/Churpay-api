create extension if not exists pgcrypto;

create table if not exists church_projects (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  fund_id uuid references funds(id) on delete set null,
  title text not null,
  slug text,
  summary text,
  story text,
  cover_image_url text,
  target_amount numeric(12,2),
  currency text not null default 'ZAR',
  status text not null default 'DRAFT',
  visibility text not null default 'PUBLIC',
  starts_at timestamptz,
  ends_at timestamptz,
  approved_at timestamptz,
  approved_by uuid references members(id) on delete set null,
  created_by uuid references members(id) on delete set null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint church_projects_status_check
    check (upper(status) in ('DRAFT', 'PENDING', 'APPROVED', 'REJECTED', 'ARCHIVED')),
  constraint church_projects_visibility_check
    check (upper(visibility) in ('PUBLIC', 'CHURCH')),
  constraint church_projects_target_amount_check
    check (target_amount is null or target_amount >= 0)
);

create unique index if not exists church_projects_slug_unique
  on church_projects (lower(slug))
  where slug is not null and btrim(slug) <> '';

create index if not exists church_projects_public_idx
  on church_projects (upper(status), upper(visibility), approved_at desc, created_at desc);

create index if not exists church_projects_church_idx
  on church_projects (church_id, created_at desc);

create index if not exists church_projects_fund_idx
  on church_projects (fund_id)
  where fund_id is not null;
