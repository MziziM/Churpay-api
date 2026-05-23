alter table churches
  add column if not exists platform_fee_tier text not null default 'ENTERPRISE';

update churches
set platform_fee_tier = 'ENTERPRISE'
where platform_fee_tier is null
   or upper(trim(platform_fee_tier)) not in ('STARTER', 'GROWTH', 'CHURCH_PLUS', 'ENTERPRISE');

do $$
begin
  if not exists (
    select 1
    from pg_constraint
    where conname = 'churches_platform_fee_tier_check'
      and conrelid = 'churches'::regclass
  ) then
    alter table churches
      add constraint churches_platform_fee_tier_check
      check (platform_fee_tier in ('STARTER', 'GROWTH', 'CHURCH_PLUS', 'ENTERPRISE')) not valid;
  end if;
exception
  when undefined_table then
    null;
end
$$;

alter table churches validate constraint churches_platform_fee_tier_check;

create index if not exists idx_churches_platform_fee_tier
  on churches (platform_fee_tier);
