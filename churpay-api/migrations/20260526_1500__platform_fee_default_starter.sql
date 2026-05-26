alter table churches
  alter column platform_fee_tier set default 'STARTER';

update churches
set platform_fee_tier = 'STARTER'
where platform_fee_tier = 'ENTERPRISE'
  and upper(coalesce(operations_subscription_status, 'INACTIVE')) = 'INACTIVE';
