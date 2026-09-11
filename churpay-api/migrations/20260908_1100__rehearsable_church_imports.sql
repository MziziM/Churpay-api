alter table church_member_profiles add column if not exists custom_fields jsonb not null default '{}';
alter table church_member_profiles add column if not exists campus_id uuid references church_campuses(id);
create table if not exists church_import_batches(
 id uuid primary key default gen_random_uuid(),church_id uuid not null references churches(id) on delete cascade,
 source text not null,name text not null,status text not null default 'DRAFT' check(status in ('DRAFT','READY','RUNNING','COMPLETED','PARTIAL','UNDONE')),
 created_by uuid references members(id),created_at timestamptz not null default now(),updated_at timestamptz not null default now()
);
create table if not exists church_import_rows(
 id uuid primary key default gen_random_uuid(),batch_id uuid not null references church_import_batches(id) on delete cascade,
 ordinal integer not null,entity text not null,external_id text not null,payload jsonb not null,
 status text not null default 'PENDING' check(status in ('PENDING','APPLIED','ERROR','UNDONE','EXISTING')),
 target_table text,target_id uuid,after_snapshot jsonb,error text,applied_at timestamptz,unique(batch_id,entity,external_id)
);
create index if not exists church_import_rows_pending on church_import_rows(batch_id,status,ordinal);
create table if not exists church_external_records(
 church_id uuid not null references churches(id) on delete cascade,source text not null,entity text not null,external_id text not null,
 target_table text not null,target_id uuid not null,batch_id uuid references church_import_batches(id),
 primary key(church_id,source,entity,external_id)
);
create table if not exists church_imported_history(
 id uuid primary key default gen_random_uuid(),church_id uuid not null references churches(id) on delete cascade,
 member_pk uuid references members(id),entity text not null,external_id text not null,occurred_at timestamptz,
 description text,amount numeric(14,2),currency text,payload jsonb not null,created_at timestamptz not null default now()
);
