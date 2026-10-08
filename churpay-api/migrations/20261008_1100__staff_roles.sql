-- Staff roles in the owner portal (founder 2026-10-08: "build all"): an accountant sees Finance (read-only), an HR
-- person runs HR (approving and paying a pay run stays the owner's), a standby person sees Today and the alerts.
-- Like SALES, each is refused by every ordinary super route; only routes that name the role let it in.
alter table super_admin_credentials drop constraint if exists super_admin_credentials_super_role_check;
alter table super_admin_credentials add constraint super_admin_credentials_super_role_check
  check (super_role in ('OWNER', 'SUPPORT', 'SALES', 'ACCOUNTANT', 'HR', 'STANDBY'));

create table if not exists company_staff (
  id uuid primary key default gen_random_uuid(),
  email text not null,
  full_name text not null,
  phone text,
  role text not null check (role in ('ACCOUNTANT', 'HR', 'STANDBY')),
  active boolean not null default true,
  created_by text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);
create unique index if not exists uq_company_staff_email on company_staff (lower(email));
