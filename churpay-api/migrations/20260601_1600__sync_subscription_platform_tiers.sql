-- A Growth/Church+ subscription or trial must unlock the matching platform tier.
-- Otherwise Super can show TRIAL while feature gates and platform fees still behave
-- like Starter.

update churches c
set platform_fee_tier = 'CHURCH_PLUS'
from church_subscriptions s
where s.church_id = c.id
  and s.status in ('TRIALING', 'ACTIVE', 'PAST_DUE', 'GRACE')
  and s.plan_code in ('CHURCH_PLUS_MONTHLY', 'CHURCH_PLUS_ANNUAL')
  and coalesce(c.platform_fee_tier, 'STARTER') in ('STARTER', 'GROWTH', 'CHURCH_PLUS');

update churches c
set platform_fee_tier = 'GROWTH'
from church_subscriptions s
where s.church_id = c.id
  and s.status in ('TRIALING', 'ACTIVE', 'PAST_DUE', 'GRACE')
  and s.plan_code in ('GROWTH_MONTHLY', 'GROWTH_ANNUAL')
  and coalesce(c.platform_fee_tier, 'STARTER') in ('STARTER', 'GROWTH');
