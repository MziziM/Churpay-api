alter table church_groups add column if not exists discoverable boolean not null default false;
alter table church_groups add column if not exists version integer not null default 1;
create table if not exists church_group_join_requests(
 id uuid primary key default gen_random_uuid(),church_id uuid not null references churches(id) on delete cascade,
 group_id uuid not null references church_groups(id) on delete cascade,member_pk uuid not null references members(id) on delete cascade,
 message text,status text not null default 'PENDING' check(status in ('PENDING','APPROVED','DECLINED','CANCELLED')),
 reviewed_by uuid references members(id),created_at timestamptz not null default now(),updated_at timestamptz not null default now(),unique(group_id,member_pk)
);
create table if not exists church_group_posts(
 id uuid primary key default gen_random_uuid(),church_id uuid not null references churches(id) on delete cascade,
 group_id uuid not null references church_groups(id) on delete cascade,author_id uuid references members(id) on delete set null,
 message text not null,resource_url text,created_at timestamptz not null default now(),deleted_at timestamptz,deleted_by uuid references members(id)
);
create index if not exists group_posts_recent on church_group_posts(group_id,created_at desc)where deleted_at is null;
