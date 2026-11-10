-- Purchase gaps (founder 2026-11-10, "build them"): each church sets how far a supplier's invoice may differ from the
-- order (was a fixed 5%), and may stop an ask over its budget line instead of only marking it.
alter table church_purchase_settings add column if not exists tolerance_pct numeric(5,2) not null default 5
  check (tolerance_pct >= 0 and tolerance_pct <= 25);
alter table church_purchase_settings add column if not exists budget_block boolean not null default false;
