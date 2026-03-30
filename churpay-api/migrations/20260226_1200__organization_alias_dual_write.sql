-- Phase 2: organization compatibility layer.
-- Keeps church_id and organization_id in sync while we migrate code safely.

create or replace function public.sync_church_and_organization_ids()
returns trigger
language plpgsql
as $$
begin
  if new.organization_id is null and new.church_id is not null then
    new.organization_id := new.church_id;
  elsif new.church_id is null and new.organization_id is not null then
    new.church_id := new.organization_id;
  elsif new.organization_id is not null and new.church_id is not null and new.organization_id <> new.church_id then
    -- During transition, organization_id is canonical whenever both are present.
    new.church_id := new.organization_id;
  end if;
  return new;
end;
$$;

do $$
declare
  rec record;
  idx_name text;
  constraint_name text;
begin
  for rec in
    select c.table_schema, c.table_name
    from information_schema.columns c
    join information_schema.tables t
      on t.table_schema = c.table_schema
     and t.table_name = c.table_name
    where c.table_schema = 'public'
      and c.column_name = 'church_id'
      and t.table_type = 'BASE TABLE'
    order by c.table_name
  loop
    execute format('alter table %I.%I add column if not exists organization_id uuid', rec.table_schema, rec.table_name);

    execute format(
      'update %I.%I
          set organization_id = church_id
        where organization_id is null
          and church_id is not null',
      rec.table_schema,
      rec.table_name
    );

    execute format(
      'update %I.%I
          set church_id = organization_id
        where church_id is null
          and organization_id is not null',
      rec.table_schema,
      rec.table_name
    );

    execute format(
      'update %I.%I
          set church_id = organization_id
        where church_id is not null
          and organization_id is not null
          and church_id <> organization_id',
      rec.table_schema,
      rec.table_name
    );

    constraint_name := format('chk_%s_org_church_match', substr(md5(rec.table_schema || '.' || rec.table_name), 1, 20));
    if not exists (
      select 1
      from pg_constraint con
      join pg_class cls on cls.oid = con.conrelid
      join pg_namespace nsp on nsp.oid = cls.relnamespace
      where nsp.nspname = rec.table_schema
        and cls.relname = rec.table_name
        and con.conname = constraint_name
    ) then
      execute format(
        'alter table %I.%I
           add constraint %I
           check (
             organization_id is null
             or church_id is null
             or organization_id = church_id
           ) not valid',
        rec.table_schema,
        rec.table_name,
        constraint_name
      );
    end if;

    execute format(
      'alter table %I.%I
         validate constraint %I',
      rec.table_schema,
      rec.table_name,
      constraint_name
    );

    idx_name := format('idx_%s_org_id_%s', left(rec.table_name, 28), substr(md5(rec.table_schema || '.' || rec.table_name), 1, 8));
    execute format(
      'create index if not exists %I on %I.%I (organization_id)',
      idx_name,
      rec.table_schema,
      rec.table_name
    );

    execute format('drop trigger if exists trg_sync_org_church_ids on %I.%I', rec.table_schema, rec.table_name);
    execute format(
      'create trigger trg_sync_org_church_ids
         before insert or update on %I.%I
         for each row
         execute function public.sync_church_and_organization_ids()',
      rec.table_schema,
      rec.table_name
    );
  end loop;
end $$;

do $$
declare
  base_cols text;
  has_org_id boolean;
  has_org_name boolean;
  extras text := '';
begin
  select string_agg(format('c.%I', column_name), ', ' order by ordinal_position)
    into base_cols
  from information_schema.columns
  where table_schema = 'public'
    and table_name = 'churches';

  if base_cols is null then
    return;
  end if;

  select exists (
    select 1
    from information_schema.columns
    where table_schema = 'public'
      and table_name = 'churches'
      and column_name = 'organization_id'
  )
  into has_org_id;

  select exists (
    select 1
    from information_schema.columns
    where table_schema = 'public'
      and table_name = 'churches'
      and column_name = 'organization_name'
  )
  into has_org_name;

  if not has_org_id then
    extras := extras || ', c.id as organization_id';
  end if;

  if not has_org_name then
    extras := extras || ', c.name as organization_name';
  end if;

  execute format(
    'create or replace view public.organizations as
       select %s%s
       from public.churches c',
    base_cols,
    extras
  );
end $$;
