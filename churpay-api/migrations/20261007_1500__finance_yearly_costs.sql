-- Finance: a cost can repeat every year as well as every month (Apple Developer, the churpay.com domain, insurance),
-- for the "Our subscriptions" list (founder 2026-10-07: "cost is not showing the subscriptions we are using").
alter table finance_entries add column if not exists yearly boolean not null default false;
