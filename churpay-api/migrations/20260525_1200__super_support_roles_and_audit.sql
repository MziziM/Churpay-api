alter table super_admin_credentials
  add column if not exists super_role text not null default 'OWNER';

update super_admin_credentials
set super_role = 'OWNER'
where super_role is null or trim(super_role) = '';

do $$
begin
  if not exists (
    select 1
    from pg_constraint
    where conname = 'super_admin_credentials_super_role_check'
  ) then
    alter table super_admin_credentials
      add constraint super_admin_credentials_super_role_check
      check (super_role in ('OWNER', 'SUPPORT'));
  end if;
end $$;

create table if not exists super_audit_logs (
  id uuid primary key default gen_random_uuid(),
  actor_email text,
  actor_role text not null default 'OWNER',
  action text not null,
  target_type text,
  target_id text,
  church_id uuid,
  metadata jsonb not null default '{}'::jsonb,
  ip_address text,
  user_agent text,
  created_at timestamptz not null default now()
);

create index if not exists super_audit_logs_created_at_idx
  on super_audit_logs (created_at desc);

create index if not exists super_audit_logs_actor_created_at_idx
  on super_audit_logs (lower(actor_email), created_at desc);

create index if not exists super_audit_logs_church_created_at_idx
  on super_audit_logs (church_id, created_at desc);
