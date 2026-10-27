// Plan list prices from 28 October 2026 (founder 2026-10-27: the old prices plus half; members pay nothing on these
// plans). No database import, so jobs and reports can read them on their own. Churches told the old prices keep
// them through src/price-promise.js.
export const PLAN_PRICE_CENTS = Object.freeze({
  GROWTH_MONTHLY: 74900,
  GROWTH_ANNUAL: 749900,
  CHURCH_PLUS_MONTHLY: 224900,
  CHURCH_PLUS_ANNUAL: 2249900,
});

/** The plan's list price in SQL, for queries over church_subscriptions s. */
export const PLAN_LIST_PRICE_SQL = `case s.plan_code when 'CHURCH_PLUS_ANNUAL' then ${PLAN_PRICE_CENTS.CHURCH_PLUS_ANNUAL} when 'CHURCH_PLUS_MONTHLY' then ${PLAN_PRICE_CENTS.CHURCH_PLUS_MONTHLY} when 'GROWTH_ANNUAL' then ${PLAN_PRICE_CENTS.GROWTH_ANNUAL} else ${PLAN_PRICE_CENTS.GROWTH_MONTHLY} end`;
