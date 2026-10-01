-- A fund's target for each month (founder 2026-10-01: "target for this month on funds please fix it"). Finance ›
-- Funds and the overview showed "no target set" for every fund because funds had nowhere to keep one.
alter table funds add column if not exists monthly_target numeric(14,2);
