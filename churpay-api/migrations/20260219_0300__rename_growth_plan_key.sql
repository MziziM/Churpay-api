-- Normalize legacy church operations plan key to ChurPay Growth naming.

update churches
set operations_subscription_plan = 'churpay_growth_monthly_499'
where operations_subscription_plan = 'church_operations_monthly_499';
