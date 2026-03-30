alter table church_onboarding_requests
  add column if not exists subscription_plan_code text;

update church_onboarding_requests
set subscription_plan_code = coalesce(nullif(upper(subscription_plan_code), ''), 'GROWTH_MONTHLY')
where subscription_plan_code is null
   or upper(subscription_plan_code) not in ('GROWTH_MONTHLY', 'GROWTH_ANNUAL');

alter table church_onboarding_requests
  alter column subscription_plan_code set default 'GROWTH_MONTHLY';

do $$
begin
  if not exists (
    select 1
    from pg_constraint
    where conname = 'church_onboarding_requests_subscription_plan_code_chk'
  ) then
    alter table church_onboarding_requests
      add constraint church_onboarding_requests_subscription_plan_code_chk
      check (upper(subscription_plan_code) in ('GROWTH_MONTHLY', 'GROWTH_ANNUAL'));
  end if;
end $$;
