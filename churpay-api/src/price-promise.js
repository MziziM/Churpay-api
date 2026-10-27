// New prices (founder 2026-10-27: Growth R749, Church+ R2 249, members pay nothing on either). Churches that were
// told the old prices keep them for six months, then pay a founding price (20% off the new price) for a year, then
// the full price. A church is promised when it existed before the change, or applied before it and was approved
// later, or the owner promised it on its page (a lead that was quoted the old price).
//
// The promise is carried out through the subscription's own price override (price_cents + price_override_ends_at),
// which every bill, invoice, card plan and report already reads. syncPricePromises writes the right stage's price for
// the church's current plan; an override the owner set by hand is left alone until it ends.
import { db } from "./db.js";

export const PRICING_CHANGED_AT = new Date("2026-10-28T00:00:00+02:00");
export const OLD_PRICE_UNTIL = new Date("2027-04-30T23:59:59+02:00");
export const FOUNDING_PRICE_UNTIL = new Date("2028-04-30T23:59:59+02:00");

export const OLD_PRICE_CENTS = Object.freeze({
  GROWTH_MONTHLY: 49900,
  GROWTH_ANNUAL: 499900,
  CHURCH_PLUS_MONTHLY: 149900,
  CHURCH_PLUS_ANNUAL: 1499900,
});
export const FOUNDING_PRICE_CENTS = Object.freeze({
  GROWTH_MONTHLY: 59900,
  GROWTH_ANNUAL: 599900,
  CHURCH_PLUS_MONTHLY: 179900,
  CHURCH_PLUS_ANNUAL: 1799900,
});

/** Which part of the promise applies on a date: the old price, the founding price, or none (full price). */
export function promiseStage(now = new Date()) {
  const t = new Date(now).getTime();
  if (t <= OLD_PRICE_UNTIL.getTime()) return { stage: "OLD", until: OLD_PRICE_UNTIL, prices: OLD_PRICE_CENTS };
  if (t <= FOUNDING_PRICE_UNTIL.getTime()) return { stage: "FOUNDING", until: FOUNDING_PRICE_UNTIL, prices: FOUNDING_PRICE_CENTS };
  return null;
}

export function promisedPriceCents(planCode, now = new Date()) {
  const s = promiseStage(now);
  const cents = s ? s.prices[String(planCode || "").toUpperCase()] : null;
  return cents ? { cents, until: s.until, stage: s.stage } : null;
}

function sameTime(a, b) {
  if (!a || !b) return !a && !b;
  return new Date(a).getTime() === new Date(b).getTime();
}

/**
 * Write each promised church's price for its current plan onto its subscription. Skips a church whose subscription
 * carries the owner's own price that is still running (it is not the price this promise last wrote).
 */
export async function syncPricePromises({ churchId = null, now = new Date(), client = db } = {}) {
  const rows = await client.any(
    `select p.church_id, p.applied_cents, p.applied_until, s.plan_code, s.price_cents, s.price_override_ends_at
       from church_price_promises p join church_subscriptions s on s.church_id = p.church_id
      where ($1::uuid is null or p.church_id = $1::uuid)`,
    [churchId]
  );
  let changed = 0;
  for (const r of rows) {
    const want = promisedPriceCents(r.plan_code, now);
    if (!want) continue; // the promise has ended: the override it wrote has ended with it
    const current = r.price_cents == null ? null : Number(r.price_cents);
    // ours: the price this promise last wrote, or the old list price stored with no end (older subscriptions)
    const ours = current != null && ((current === Number(r.applied_cents) && sameTime(r.price_override_ends_at, r.applied_until))
      || (!r.price_override_ends_at && current === OLD_PRICE_CENTS[String(r.plan_code || "").toUpperCase()]));
    const ownerPriceRunning = current != null && !ours && (!r.price_override_ends_at || new Date(r.price_override_ends_at) >= new Date(now));
    if (ownerPriceRunning) continue;
    if (current === want.cents && sameTime(r.price_override_ends_at, want.until)) continue;
    await client.tx(async (t) => {
      await t.none(
        `update church_subscriptions set price_cents = $2, price_override_ends_at = $3, price_override_cycle_limit = null, updated_at = now()
          where church_id = $1`,
        [r.church_id, want.cents, want.until]
      );
      await t.none(
        "update church_price_promises set applied_cents = $2, applied_until = $3, applied_stage = $4, updated_at = now() where church_id = $1",
        [r.church_id, want.cents, want.until, want.stage]
      );
    });
    changed += 1;
  }
  return { checked: rows.length, changed };
}

/** Promise a church the old prices (approval of a request sent before the change, or the owner's button). */
export async function promiseOldPrice(churchId, { source = "OWNER", note = null, actor = null, client = db } = {}) {
  await client.none(
    `insert into church_price_promises (church_id, source, note, created_by) values ($1, $2, $3, $4)
     on conflict (church_id) do nothing`,
    [churchId, source, note, actor]
  );
  return syncPricePromises({ churchId, client });
}

/** At approval: a church that applied before the prices changed keeps the old prices. */
export async function promiseOldPriceIfAppliedBefore(churchId, { client = db } = {}) {
  const req = await client.oneOrNone(
    "select created_at from church_onboarding_requests where approved_church_id = $1 order by created_at limit 1",
    [churchId]
  );
  if (!req?.created_at || new Date(req.created_at) >= PRICING_CHANGED_AT) return null;
  return promiseOldPrice(churchId, { source: "APPLIED_BEFORE", note: "Applied before the prices changed", client });
}

export async function loadPricePromise(churchId, { client = db } = {}) {
  const row = await client.oneOrNone("select * from church_price_promises where church_id = $1", [churchId]);
  if (!row) return null;
  const s = promiseStage();
  return {
    source: row.source,
    note: row.note,
    createdAt: row.created_at,
    stage: s?.stage || "ENDED",
    oldUntil: OLD_PRICE_UNTIL.toISOString(),
    foundingUntil: FOUNDING_PRICE_UNTIL.toISOString(),
  };
}
