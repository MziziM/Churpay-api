// One cash gift per tap. Two taps at the same instant (or a retry on a slow connection) used to save two gifts
// (2026-11-27 break test). The first request claims the gift for 15 seconds; an identical one inside that time waits
// for the first and answers with the same gift.
import crypto from "node:crypto";

export const CASH_TAP_SECONDS = 15;
export const CASH_MAX_AMOUNT = 1_000_000;

/** A cash amount in rands and cents, or null when it is not a real amount (R0.001, a 15-digit figure). */
export function cleanCashAmount(value) {
  const n = Number(value);
  if (!Number.isFinite(n)) return null;
  const cents = Math.round(n * 100);
  if (cents < 1 || cents > CASH_MAX_AMOUNT * 100) return null;
  return cents / 100;
}

export function cashTapKey(parts) {
  return crypto.createHash("sha256").update(parts.map((p) => String(p ?? "")).join("|")).digest("hex");
}

/** { first: true, done(intentId) } for the first tap; { first: false, key } for a repeat. Never blocks a gift on its own failure. */
export async function claimCashGiftTap(db, parts) {
  const key = cashTapKey(parts);
  try {
    await db.none(`delete from cash_gift_taps where created_at < now() - interval '${CASH_TAP_SECONDS} seconds'`);
    const row = await db.oneOrNone("insert into cash_gift_taps (tap_key) values ($1) on conflict (tap_key) do nothing returning tap_key", [key]);
    if (!row) return { first: false, key };
    return { first: true, key, done: (intentId) => db.none("update cash_gift_taps set payment_intent_id = $2 where tap_key = $1", [key, intentId]).catch(() => {}) };
  } catch (err) {
    if (err?.code !== "42P01") console.error("[cash-gift-taps] claim failed", err?.message || err);
    return { first: true, key, done: async () => {} };
  }
}

/** Answers a repeated tap with the first tap's gift, once it is saved. */
export async function answerRepeatedCashTap(db, res, tap, { wait = (ms) => new Promise((r) => setTimeout(r, ms)) } = {}) {
  for (let i = 0; i < 16; i += 1) {
    const row = await db.oneOrNone(
      `select pi.id as "paymentIntentId", t.id as "transactionId", t.reference, pi.status, pi.amount, pi.service_date as "serviceDate"
         from cash_gift_taps c join payment_intents pi on pi.id = c.payment_intent_id
         left join transactions t on t.payment_intent_id = pi.id
        where c.tap_key = $1 limit 1`, [tap.key]);
    if (row && row.transactionId) return res.status(200).json({ ...row, amount: Number(row.amount), method: "CASH", repeated: true });
    await wait(250);
  }
  return res.status(409).json({ error: "This gift is already being saved. Check your giving history before trying again.", code: "CASH_GIFT_REPEATED" });
}
