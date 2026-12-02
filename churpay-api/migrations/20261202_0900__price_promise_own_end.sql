-- Old prices chosen at approval (founder 2026-12-02: "churches we spoke to before we changed our prices, for a year we
-- give them 499 growth plan ... then after a year we go to new prices ... an option to choose when approving"). Such a
-- promise ends twelve months after approval, on its own date; the promises made before keep 30 April 2027 (null here).
alter table church_price_promises add column if not exists until_at timestamptz;
alter table church_price_promises drop constraint if exists church_price_promises_source_check;
alter table church_price_promises add constraint church_price_promises_source_check
  check (source in ('EXISTING', 'APPLIED_BEFORE', 'OWNER', 'APPROVAL'));
