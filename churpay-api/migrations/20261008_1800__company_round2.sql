-- Owner portal gaps, round 2 (founder 2026-10-08: "build round 2"): staff reviews, a document library, supplier
-- contracts on the company record, and the leaving step (handled in code; it uses the existing end_date and LEFT).

create table if not exists team_reviews (
  id uuid primary key default gen_random_uuid(),
  employee_id uuid not null references team_pay_employees(id) on delete cascade,
  period text not null,                                -- "2026 Q4", "Probation", "Mid-year"
  held_on date not null,
  went_well text,
  to_improve text,
  goals text,                                          -- what they aim for until the next review
  rating smallint check (rating between 1 and 5),
  next_review_on date,
  shared boolean not null default true,                -- they read it in the app under Claims and leave
  reviewer text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);
create index if not exists team_reviews_employee_idx on team_reviews (employee_id, held_on desc);

create table if not exists company_documents (
  id uuid primary key default gen_random_uuid(),
  title text not null,
  category text not null default 'OTHER' check (category in ('SALES', 'BRAND', 'TRAINING', 'TEMPLATE', 'LEGAL', 'OTHER')),
  description text,
  link text,                                           -- a Canva, Drive or website link instead of (or as well as) a file
  shared boolean not null default true,                -- the team sees it on their own page
  sort integer not null default 100,
  created_by text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

alter table company_files drop constraint if exists company_files_owner_kind_check;
alter table company_files add constraint company_files_owner_kind_check check (owner_kind in ('ITEM', 'POLICY', 'MINUTE', 'DOC'));

-- suppliers and their contracts sit on the company record: a notice date before the end becomes a deadline
alter table company_record_items drop constraint if exists company_record_items_section_check;
alter table company_record_items add constraint company_record_items_section_check check (section in ('RECORD', 'OWNERS', 'SUPPLIER'));
alter table company_record_items add column if not exists notice_days integer check (notice_days is null or notice_days between 0 and 365);
alter table company_record_items add column if not exists cost_cents bigint check (cost_cents is null or cost_cents >= 0);
alter table company_record_items add column if not exists cost_period text check (cost_period is null or cost_period in ('MONTH', 'YEAR', 'ONCE'));
