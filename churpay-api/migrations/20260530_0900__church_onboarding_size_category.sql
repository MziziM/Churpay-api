alter table church_onboarding_requests
  add column if not exists church_size_category text;

do $$
begin
  if not exists (
    select 1
    from pg_constraint
    where conname = 'church_onboarding_requests_church_size_category_chk'
  ) then
    alter table church_onboarding_requests
      add constraint church_onboarding_requests_church_size_category_chk
      check (
        church_size_category is null
        or church_size_category in ('0_99', '100_499', '500_PLUS')
      );
  end if;
end $$;

create index if not exists idx_church_onboarding_requests_church_size_category
  on church_onboarding_requests (church_size_category, created_at desc);

alter table if exists church_onboarding_requests
  drop constraint if exists church_onboarding_requests_subscription_plan_code_chk;

alter table if exists church_onboarding_requests
  add constraint church_onboarding_requests_subscription_plan_code_chk
  check (
    upper(subscription_plan_code) in (
      'STARTER_FREE',
      'GROWTH_MONTHLY',
      'GROWTH_ANNUAL',
      'CHURCH_PLUS_MONTHLY',
      'CHURCH_PLUS_ANNUAL'
    )
  );

alter table if exists church_subscriptions
  drop constraint if exists church_subscriptions_plan_valid;

alter table if exists church_subscriptions
  add constraint church_subscriptions_plan_valid
  check (
    plan_code in (
      'GROWTH_MONTHLY',
      'GROWTH_ANNUAL',
      'CHURCH_PLUS_MONTHLY',
      'CHURCH_PLUS_ANNUAL'
    )
  );
